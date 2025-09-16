using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using Apache.Arrow;
using Apache.Arrow.C;
using Apache.Arrow.Ipc;
using DeltaLake.Bridge.Interop;
using DeltaLake.Errors;
using DeltaLake.Table;
using ICancellationToken = System.Threading.CancellationToken;

namespace DeltaLake.Bridge
{
  /// <summary>
  /// Reference to unmanaged delta table from Delta Rust.
  /// </summary>
  internal class Table : SafeHandle
  {
#if !NETCOREAPP
        private unsafe delegate void MetadataRelease(Interop.TableMetadata* metadata);
#endif

    internal static readonly ByteArrayRef SaveModeAppend = ByteArrayRef.FromUTF8("append");
    internal static readonly ByteArrayRef SaveModeOverwrite = ByteArrayRef.FromUTF8("overwrite");
    internal static readonly ByteArrayRef SaveModeError = ByteArrayRef.FromUTF8("error");
    internal static readonly ByteArrayRef SaveModeIfgnore = ByteArrayRef.FromUTF8("ignore");

    internal readonly Runtime _runtime;

    internal unsafe RawDeltaTable* RawPtr => (RawDeltaTable*)handle;

    /// <summary>
    /// Initializes a new instance of the <see cref="Table"/> class.
    /// </summary>
    /// <param name="runtime">The Delta RS Runtime.</param>
    /// <param name="inner">The inner table pointer.</param>
    internal unsafe Table(Runtime runtime, RawDeltaTable* inner)
        : base(IntPtr.Zero, true)
    {
      _runtime = runtime;
      SetHandle((IntPtr)inner);
    }

    #region Delta Rust table operations

    internal virtual async Task LoadVersionAsync(ulong version, ICancellationToken cancellationToken)
    {
      var tcs = new TaskCompletionSource<bool>();
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_load_version(
            _runtime.RawPtr,
              RawPtr,
              new IntPtr((long)version),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<TableEmptyCallback>((fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tcs.TrySetCanceled(cancellationToken);
                  return;
                }

                if (fail != null)
                {
                  tcs.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  tcs.TrySetResult(true);
                }
              }));
        }

        await tcs.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task LoadTimestampAsync(long timestampMilliseconds, ICancellationToken cancellationToken)
    {
      var tcs = new TaskCompletionSource<bool>();
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_load_with_datetime(
            _runtime.RawPtr,
              RawPtr,
              new IntPtr(timestampMilliseconds),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<TableEmptyCallback>((fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tcs.TrySetCanceled(cancellationToken);
                  return;
                }

                if (fail != null)
                {
                  tcs.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  tcs.TrySetResult(true);
                }
              }));
        }

        await tcs.Task.ConfigureAwait(true);
      }
    }

    internal virtual long Version()
    {
      unsafe
      {
        return Methods.table_version(RawPtr).ToInt64();
      }
    }

    internal virtual string Uri()
    {
      unsafe
      {
        var uri = Methods.table_uri(RawPtr);
        try
        {
          if (uri == null)
          {
            return string.Empty;
          }


          return ByteArrayRef.StrictUTF8.GetString(uri->data, (int)uri->size);
        }
        finally
        {
          Methods.byte_array_free(_runtime.RawPtr, uri);
        }
      }
    }

    internal virtual string[] FileUris()
    {
      unsafe
      {
        return GetStringArray(Methods.table_file_uris(_runtime.RawPtr, RawPtr, null));
      }
    }

    internal virtual string[] Files()
    {
      unsafe
      {
        return GetStringArray(Methods.table_files(_runtime.RawPtr, RawPtr, null));
      }
    }

    internal virtual ProtocolInfo ProtocolVersions()
    {
      unsafe
      {
        var response = Methods.table_protocol_versions(_runtime.RawPtr, RawPtr);
        return new ProtocolInfo
        {
          MinimumReaderVersion = response.min_reader_version,
          MinimumWriterVersion = response.min_writer_version,
        };
      }
    }

    internal virtual Schema Schema()
    {
      unsafe
      {
        var result = Methods.table_schema(_runtime.RawPtr, RawPtr);
        if (result.error != null)
        {
          throw DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, result.error);
        }

        var schemaPointer = (CArrowSchema*)result.bytes;
        try
        {
          return CArrowSchemaImporter.ImportSchema(schemaPointer);
        }
        finally
        {
          CArrowSchema.Free(schemaPointer);
        }
      }
    }

    internal virtual async Task<string> InsertAsync(
        IReadOnlyCollection<RecordBatch> records,
        Schema schema,
        InsertOptions options,
        ICancellationToken cancellationToken)
    {
      if (records.Count == 0)
      {
        return string.Empty;
      }

      using var stream = new RecordBatchReader(records, schema);
      return await InsertAsync(stream, options, cancellationToken).ConfigureAwait(false);
    }

    internal virtual async Task<string> InsertAsync(
        IArrowArrayStream stream,
        InsertOptions options,
        ICancellationToken cancellationToken)
    {
      var tsc = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      using (var scope = new Scope())
      {
        unsafe
        {
          var ffiStream = CArrowArrayStream.Create();
          CArrowArrayStreamExporter.ExportArrayStream(stream, ffiStream);
          Methods.table_insert(
            _runtime.RawPtr,
            RawPtr,
            ffiStream,
            scope.Pointer(scope.ByteArray(options.Predicate)),
            scope.Pointer(ConvertSaveMode(options.SaveMode).Ref),
            new UIntPtr(options.MaxRowsPerGroup),
            (byte)(options.OverwriteSchema ? 1 : 0),
            scope.CancellationToken(cancellationToken),
            scope.FunctionPointer<GenericErrorCallback>((success, fail) =>
            {
              try
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tsc.TrySetCanceled(cancellationToken);
                  return;
                }

                if (fail != null)
                {
                  tsc.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  tsc.TrySetResult("{}");
                }
              }
              finally {
                CArrowArrayStream.Free(ffiStream);
              }
            }));
        }
        return await tsc.Task.ConfigureAwait(true);
      }
    }

    internal virtual async Task<string> MergeAsync(
        string query,
        IReadOnlyCollection<RecordBatch> records,
        Schema schema,
        ICancellationToken cancellationToken)
    {
      if (records.Count == 0)
      {
        return string.Empty;
      }

      var tsc = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      using (var scope = new Scope())
      {
        using (var stream = new RecordBatchReader(records, schema))
        {
          unsafe
          {
            var ffiStream = CArrowArrayStream.Create();
            CArrowArrayStreamExporter.ExportArrayStream(stream, ffiStream);
            Methods.table_merge(
              _runtime.RawPtr,
              RawPtr,
              scope.Pointer(scope.ByteArray(query)),
              ffiStream,
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<GenericErrorCallback>((success, fail) =>
              {
                try
                {
                  if (cancellationToken.IsCancellationRequested)
                  {
                    tsc.TrySetCanceled(cancellationToken);
                    return;
                  }

                  if (fail != null)
                  {
                    tsc.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                  }
                  else
                  {
                    using var content = new ByteArray(_runtime, (Interop.ByteArray*)success);
                    var value = content.ToUTF8();
                    _ = Task.Run(() => tsc.TrySetResult(value));
                  }
                }
                finally
                {
                  CArrowArrayStream.Free(ffiStream);
                }
              }));
          }

          return await tsc.Task.ConfigureAwait(false);
        }
      }
    }

    internal virtual async Task<IArrowArrayStream> QueryAsync(
        string query,
        string? tableName,
        ICancellationToken cancellationToken)
    {
      var tcs = new TaskCompletionSource<IArrowArrayStream>(TaskCreationOptions.RunContinuationsAsynchronously);
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_query(
            _runtime.RawPtr,
            RawPtr,
            scope.Pointer(scope.ByteArray(query)),
            scope.Pointer(scope.ByteArray(tableName)),
            scope.CancellationToken(cancellationToken),
            scope.FunctionPointer<GenericErrorCallback>((success, fail) =>
            {
              if (cancellationToken.IsCancellationRequested)
              {
                if (success != null)
                {
                    CArrowArrayStream.Free((CArrowArrayStream*)success);
                }
                tcs.TrySetCanceled(cancellationToken);
                return;
              }

              if (fail != null)
              {
                if (success != null)
                {
                    CArrowArrayStream.Free((CArrowArrayStream*)success);
                }
                tcs.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
              }
              else
              {
                var stream = CArrowArrayStreamImporter.ImportArrayStream((CArrowArrayStream*)success);
                if (!tcs.TrySetResult(stream))
                {
                  stream.Dispose();
                }
              }
            }));
        }

        return await tcs.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task<string> DeleteAsync(string predicate, ICancellationToken cancellationToken)
    {
      var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_delete(
              _runtime.RawPtr,
              RawPtr,
              scope.Pointer(scope.ByteArray(predicate)),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<GenericErrorCallback>((success, fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tcs.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tcs.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  using var content = new ByteArray(_runtime, (Interop.ByteArray*)success);
                  var value = content.ToUTF8();
                  _ = Task.Run(() => tcs.TrySetResult(value));
                }
              }));

        }

        return await tcs.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task<string> UpdateAsync(string query, ICancellationToken cancellationToken)
    {
      var tcs = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_update(
              _runtime.RawPtr,
              RawPtr,
              scope.Pointer(scope.ByteArray(query)),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<GenericErrorCallback>((success, fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tcs.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tcs.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  using var content = new ByteArray(_runtime, (Interop.ByteArray*)success);
                  var result = content.ToUTF8();
                  _ = Task.Run(() => tcs.TrySetResult(result));
                }
              }));

        }

        return await tcs.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task<byte[]> HistoryAsync(ulong limit, ICancellationToken cancellationToken)
    {
      var tcs = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.history(
              _runtime.RawPtr,
              RawPtr,
              new UIntPtr(limit),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<GenericErrorCallback>((success, fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tcs.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tcs.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  using var content = new ByteArray(_runtime, (Interop.ByteArray*)success);
                  var bytes = content.ToByteArray();
                  _ = Task.Run(() => tcs.TrySetResult(bytes)); ;
                }
              }));

        }

        return await tcs.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task AddConstraintAsync(IReadOnlyDictionary<string, string> constraints, IReadOnlyDictionary<string, string>? customMetadata, ICancellationToken cancellationToken)
    {
      if (constraints.Count == 0)
      {
        return;
      }

      var tsc = new TaskCompletionSource<bool>();
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_add_constraints(
              _runtime.RawPtr,
              RawPtr,
              scope.Dictionary(_runtime, constraints),
              customMetadata == null ? null : scope.Dictionary(_runtime, customMetadata),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<TableEmptyCallback>((fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tsc.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tsc.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  _ = Task.Run(() => tsc.TrySetResult(true));
                }
              }));
        }

        await tsc.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task UpdateIncrementalAsync(long? maxVersion, ICancellationToken cancellationToken)
    {
      var tsc = new TaskCompletionSource<bool>();
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_update_incremental(
              _runtime.RawPtr,
              RawPtr,
              new IntPtr(maxVersion ?? -1L),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<TableEmptyCallback>((fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tsc.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tsc.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  _ = Task.Run(() => tsc.TrySetResult(true));
                }
              }));

        }

        await tsc.Task.ConfigureAwait(false);
      }
    }

    internal virtual DeltaLake.Table.TableMetadata Metadata()
    {
      unsafe
      {
        var result = Methods.table_metadata(_runtime.RawPtr, RawPtr);
        if (result.error != null)
        {
          throw DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, result.error);
        }

        try
        {
          return DeltaLake.Table.TableMetadata.FromUnmanaged(result.metadata);
        }
        finally
        {
#if NETCOREAPP
          var release = (delegate* unmanaged<Interop.TableMetadata*, void>)result.metadata->release;
#else
         var release = Marshal.GetDelegateForFunctionPointer<MetadataRelease>(result.metadata->release);
#endif
          release(result.metadata);
        }
      }
    }

    internal virtual async Task RestoreAsync(RestoreOptions options, ICancellationToken cancellationToken)
    {
      var tsc = new TaskCompletionSource<bool>();
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_restore(
              _runtime.RawPtr,
              RawPtr,
              new IntPtr(options.Timestamp?.ToUnixTimeMilliseconds() ?? (long?)options.Version ?? 0),
              BoolAsByte(options.Timestamp.HasValue),
              BoolAsByte(options.IgnoreMissingFiles),
              BoolAsByte(options.ProtocolDowngradeAllowed),
              scope.Dictionary(_runtime, options.CustomMetadata),
              scope.CancellationToken(cancellationToken),
              scope.FunctionPointer<TableEmptyCallback>((fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tsc.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tsc.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  _ = Task.Run(() => tsc.TrySetResult(true));
                }
              }));
        }

        await tsc.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task OptimizeAsync(DeltaLake.Table.OptimizeOptions options, ICancellationToken cancellationToken)
    {
      var tsc = new TaskCompletionSource<bool>();
      using (var scope = new Scope())
      {
        unsafe
        {
          var interopOptions = new Interop.OptimizeOptions
          {
            has_max_concurrent_tasks = BoolAsByte(options.MaxConcurrentTasks.HasValue),
            max_concurrent_tasks = options.MaxConcurrentTasks.GetValueOrDefault(),

            has_max_spill_size = BoolAsByte(options.MaxSpillSize.HasValue),
            max_spill_size = new UIntPtr(options.MaxSpillSize.GetValueOrDefault()),

            has_min_commit_interval = BoolAsByte(options.MinCommitInterval.HasValue),
            min_commit_interval = new UIntPtr((ulong)options.MinCommitInterval.GetValueOrDefault().Ticks),

            has_preserve_insertion_order = BoolAsByte(options.PreserveInsertionOrder.HasValue),
            preserve_insertion_order = BoolAsByte(options.PreserveInsertionOrder.GetValueOrDefault()),

            has_target_size = BoolAsByte(options.TargetSize.HasValue),
            target_size = new UIntPtr(options.TargetSize.GetValueOrDefault()),

            zorder_columns = scope.ArrayPointer(options.ZOrderColumns?.Select(x => scope.ByteArray(x)).ToArray() ?? System.Array.Empty<Interop.ByteArrayRef>()),
            zorder_columns_count = (nuint)(options.ZOrderColumns?.Count ?? 0),

            optimize_type = (uint)options.OptimizeType,
          };

          Methods.table_optimize(
              _runtime.RawPtr,
              RawPtr,
              scope.Pointer(interopOptions),
              scope.FunctionPointer<GenericErrorCallback>((_success, fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tsc.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tsc.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  _ = Task.Run(() => tsc.TrySetResult(true));
                }
              }));
        }

        await tsc.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task VacuumAsync(DeltaLake.Table.VacuumOptions options, ICancellationToken cancellationToken)
    {
      var tsc = new TaskCompletionSource<bool>();
      using (var scope = new Scope())
      {
        unsafe
        {
          var interopOptions = new Interop.VacuumOptions
          {
            dry_run = BoolAsByte(options.DryRun),
            retention_hours = new UIntPtr(options.RetentionHours ?? 0),
            enforce_retention_duration = BoolAsByte(options.RetentionHours != null),
            custom_metadata = options.CustomMetadata != null ? scope.Dictionary(_runtime, options.CustomMetadata!) : null,
          };

          Methods.table_vacuum(
              _runtime.RawPtr,
              RawPtr,
              scope.Pointer(interopOptions),
              scope.FunctionPointer<GenericErrorCallback>((_success, fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tsc.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tsc.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  _ = Task.Run(() => tsc.TrySetResult(true));
                }
              }));
        }

        await tsc.Task.ConfigureAwait(false);
      }
    }

    internal virtual async Task CheckpointAsync(ICancellationToken cancellationToken)
    {
      var tsc = new TaskCompletionSource<bool>();
      using (var scope = new Scope())
      {
        unsafe
        {
          Methods.table_checkpoint(
              _runtime.RawPtr,
              RawPtr,
              null,
              scope.FunctionPointer<TableEmptyCallback>((fail) =>
              {
                if (cancellationToken.IsCancellationRequested)
                {
                  tsc.TrySetCanceled(cancellationToken);
                }
                else if (fail != null)
                {
                  tsc.TrySetException(DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, fail));
                }
                else
                {
                  _ = Task.Run(() => tsc.TrySetResult(true));
                }
              }));
        }

        await tsc.Task.ConfigureAwait(false);
      }
    }

    #endregion Delta Rust table operations

    #region SafeHandle implementation

    /// <inheritdoc />
    public override bool IsInvalid => handle == IntPtr.Zero;

    /// <inheritdoc />
    protected override unsafe bool ReleaseHandle()
    {
      if (IsInvalid) return false;

      Methods.table_free((RawDeltaTable*)handle);
      return true;
    }

    #endregion SafeHandle implementation

    #region Helper methods

    internal static ByteArrayRef ConvertSaveMode(SaveMode saveMode) =>
        saveMode switch
        {
          SaveMode.Append => SaveModeAppend,
          SaveMode.Overwrite => SaveModeOverwrite,
          SaveMode.ErrorIfExists => SaveModeError,
          SaveMode.Ignore => SaveModeIfgnore,
          _ => throw new ArgumentOutOfRangeException(nameof(saveMode)),
        };

    private static byte BoolAsByte(bool input) =>
        input switch
        {
          true => 1,
          false => 0,
        };

    private unsafe string[] GetStringArray(GenericOrError genericOrError)
    {
      if (genericOrError.error != null)
      {
        throw DeltaRuntimeException.FromDeltaTableError(_runtime.RawPtr, genericOrError.error);
      }

      try
      {
        if (genericOrError.bytes == null)
        {
          return System.Array.Empty<string>();
        }

        var dynamicArray = (DynamicArray*)genericOrError.bytes;
        var uris = new string[(int)dynamicArray->size];
        for (var i = 0; i < uris.Length; i++)
        {
          var instance = dynamicArray->data + i;
          uris[i] = ByteArrayRef.StrictUTF8.GetString(instance->data, (int)instance->size);
        }

        return uris;
      }
      finally
      {
        Methods.dynamic_array_free(_runtime.RawPtr, (DynamicArray*)genericOrError.bytes);
      }
    }

    #endregion Helper methods
  }
}
