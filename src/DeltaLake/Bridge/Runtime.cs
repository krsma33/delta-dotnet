using System;
using System.Buffers;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Apache.Arrow.C;
using DeltaLake.Errors;

namespace DeltaLake.Bridge
{
  /// <summary>
  /// Core-owned Delta Rust runtime provisions physical Delta Tables at the
  /// storage level and delta-rs owned pointers to the table.
  /// </summary>
  internal class Runtime : SafeHandle
  {
    /// <summary>
    /// Gets the pointer to the bridged delta-rs runtime.
    /// </summary>
    internal unsafe Interop.Runtime* RawPtr => (Interop.Runtime*)handle;

    /// <summary>
    /// Initializes a new instance of the <see cref="Runtime"/> class.
    /// </summary>
    /// <param name="options">Engine options.</param>
    /// <exception cref="InvalidOperationException">Any internal core error.</exception>
    internal Runtime(DeltaLake.Table.EngineOptions options)
        : base(IntPtr.Zero, true)
    {
      unsafe
      {
        var res = Interop.Methods.runtime_new(null);
        // If it failed, copy byte array, free runtime and byte array. Otherwise just
        // return runtime.
        if (res.fail != null)
        {
          try
          {
            var message = ByteArrayRef.StrictUTF8.GetString(res.fail->data, (int)res.fail->size);
            throw new InvalidOperationException(message);
          }
          finally
          {
            Interop.Methods.byte_array_free(res.runtime, res.fail);
            Interop.Methods.runtime_free(res.runtime);
          }
        }
        SetHandle((IntPtr)res.runtime);
      }
    }

    internal virtual async Task<IntPtr> LoadTablePtrAsync(
        DeltaLake.Table.TableOptions options,
        System.Threading.CancellationToken cancellationToken)
    {
      var buffer = ArrayPool<byte>.Shared.Rent(System.Text.Encoding.UTF8.GetByteCount(options.TableLocation));
      try
      {
#if NETCOREAPP
        var encodedLength = System.Text.Encoding.UTF8.GetBytes(options.TableLocation, buffer);
#else
        var encodedLength = System.Text.Encoding.UTF8.GetBytes(
            options.TableLocation, 0, options.TableLocation.Length, buffer, 0);
#endif
        return await LoadTablePtrAsync(buffer.AsMemory(0, encodedLength), options, cancellationToken)
            .ConfigureAwait(false);
      }
      finally
      {
        ArrayPool<byte>.Shared.Return(buffer);
      }
    }

    internal virtual async Task<IntPtr> LoadTablePtrAsync(
        Memory<byte> tableUri,
        DeltaLake.Table.TableOptions options,
        System.Threading.CancellationToken cancellationToken)
    {
      var tcs = new TaskCompletionSource<IntPtr>();
      using (var scope = new Scope())
      {
        unsafe
        {
          var nativeOptions = new Interop.TableOptions()
          {
            version = new IntPtr(options.Version.HasValue ? unchecked((long)options.Version.Value) : -1L),
            without_files = (byte)(options.WithoutFiles ? 1 : 0),
            log_buffer_size = options.LogBufferSize ?? (nuint)0,
            storage_options = options.StorageOptions != null ? scope.Dictionary(this, options.StorageOptions) : null,
          };
          Interop.Methods.table_new(
              RawPtr,
              scope.Pointer(scope.ByteArray(tableUri)),
              scope.Pointer(nativeOptions),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<Interop.TableNewCallback>((success, fail) =>
          {
            // Callback executes on FFI thread; marshal to thread pool
            _ = Task.Run(() =>
            {
              if (cancellationToken.IsCancellationRequested)
              {
                tcs.TrySetCanceled(cancellationToken);
                return;
              }

              if (fail != null)
              {
                tcs.TrySetException(
                                DeltaRuntimeException.FromDeltaTableError(RawPtr, fail));
              }
              else
              {
                tcs.TrySetResult((IntPtr)success);
              }
            });
          }));
        }

        return await tcs.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task<IntPtr> CreateTablePtrAsync(
        DeltaLake.Table.TableCreateOptions options,
        System.Threading.CancellationToken cancellationToken)
    {
      var tcs = new TaskCompletionSource<IntPtr>();
      using (var scope = new Scope())
      {
        unsafe
        {
          var nativeSchema = CArrowSchema.Create();
          try
          {
            CArrowSchemaExporter.ExportSchema(options.Schema, nativeSchema);
            var saveMode = Table.ConvertSaveMode(options.SaveMode);
            var nativeOptions = new Interop.TableCreatOptions()
            {
              table_uri = scope.ByteArray(options.TableLocation),
              schema = nativeSchema,
              partition_by = scope.ArrayPointer(options.PartitionBy.Select(x => scope.ByteArray(x)).ToArray()),
              partition_count = (nuint)options.PartitionBy.Count,
              mode = saveMode.Ref,
              name = scope.ByteArray(options.Name),
              description = scope.ByteArray(options.Description),
              configuration = scope.Dictionary(this, options.Configuration ?? new Dictionary<string, string>()),
              custom_metadata = scope.Dictionary(this, options.CustomMetadata ?? new Dictionary<string, string>()),
              storage_options = scope.Dictionary(this, options.StorageOptions ?? new Dictionary<string, string>()),
            };
            Interop.Methods.create_deltalake(
                RawPtr,
                scope.Pointer(nativeOptions),
                scope.CancellationToken(cancellationToken),
                scope.FunctionPointer<Interop.TableNewCallback>((success, fail) =>
                {
                  _ = Task.Run(() =>
                  {
                    try
                    {
                      if (cancellationToken.IsCancellationRequested)
                      {
                        tcs.TrySetCanceled(cancellationToken);
                        return;
                      }

                      if (fail != null)
                      {
                        tcs.TrySetException(
                          DeltaRuntimeException.FromDeltaTableError(RawPtr, fail));
                      }
                      else
                      {
                        tcs.TrySetResult((IntPtr)success);
                      }
                    }
                    finally
                    {
                      CArrowSchema.Free(nativeSchema);
                    }
                  });
                }));
          }
          catch
          {
            CArrowSchema.Free(nativeSchema);
            throw;
          }
        }
        return await tcs.Task.ConfigureAwait(false);
      }
    }

    /// <summary>
    /// Free a byte array.
    /// </summary>
    /// <param name="byteArray">Byte array to free.</param>
    internal unsafe void FreeByteArray(Interop.ByteArray* byteArray)
    {
      Interop.Methods.byte_array_free(RawPtr, byteArray);
    }

    /// <summary>
    /// Free a map.
    /// </summary>
    /// <param name="map">Map to free.</param>
    internal unsafe void FreeMap(Interop.Map* map)
    {
      Interop.Methods.map_free(RawPtr, map);
    }

    #region SafeHandle implementation

    /// <inheritdoc />
    public override unsafe bool IsInvalid => handle == IntPtr.Zero;

    /// <inheritdoc />
    protected override unsafe bool ReleaseHandle()
    {
      if (IsInvalid) return false;
      Interop.Methods.runtime_free(RawPtr);
      return true;
    }

    #endregion SafeHandle implementation
  }
}
