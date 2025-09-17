using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;

namespace DeltaLake.Bridge
{
    internal sealed class Map : SafeHandle
    {
        private unsafe Map(Runtime runtime, Interop.Map* inner)
            : base(IntPtr.Zero, true)
        {
            SetHandle((IntPtr)inner);
            this.runtime = runtime;
        }

        private readonly Runtime runtime;
        public unsafe Interop.Map* Ref => (Interop.Map*)handle;

        public override bool IsInvalid => handle == IntPtr.Zero;

        public static unsafe Map FromDictionary(Runtime runtime, IReadOnlyCollection<KeyValuePair<string, string>> source)
        {
            var map = Interop.Methods.map_new(runtime.RawPtr, (nuint)source.Count);
            foreach (var (key, value) in source)
            {
                using var keyRef = ByteArrayRef.RentUtf8(key);
                using var valueRef = ByteArrayRef.RentUtf8(value);
                WriteTuple(map, keyRef.Ref, valueRef.Ref);
            }

            return new Map(runtime, map);
        }

        public static unsafe Map FromOptionalDictionary(Runtime runtime, IReadOnlyCollection<KeyValuePair<string, string?>> source)
        {
            var map = Interop.Methods.map_new(runtime.RawPtr, (nuint)source.Count);
            foreach (var (key, value) in source)
            {
                using var keyRef = ByteArrayRef.RentUtf8(key);
                if (value != null)
                {
                    using var valueRef = ByteArrayRef.RentUtf8(value);
                    WriteTuple(map, keyRef.Ref, valueRef.Ref);
                }
                else
                {
                    WriteSingle(map, keyRef.Ref);
                }

            }

            return new Map(runtime, map);
        }

        private static unsafe void WriteTuple(Interop.Map* map, ByteArrayRef keyRef, ByteArrayRef valueRef)
        {

            var keyRefHandle = GCHandle.Alloc(keyRef.Ref, GCHandleType.Pinned);
            try
            {
                var valueRefHandle = GCHandle.Alloc(valueRef.Ref, GCHandleType.Pinned);
                try
                {
                    Interop.Methods.map_add(
                        map,
                        (Interop.ByteArrayRef*)keyRefHandle.AddrOfPinnedObject(),
                        (Interop.ByteArrayRef*)valueRefHandle.AddrOfPinnedObject());
                }
                finally
                {
                    valueRefHandle.Free();
                }
            }
            finally
            {
                keyRefHandle.Free();
            }
        }

        private static unsafe void WriteSingle(Interop.Map* map, ByteArrayRef keyRef)
        {

            var keyRefHandle = GCHandle.Alloc(keyRef.Ref, GCHandleType.Pinned);
            try
            {
                Interop.Methods.map_add(
                    map,
                    (Interop.ByteArrayRef*)keyRefHandle.AddrOfPinnedObject(),
                    null);

            }
            finally
            {
                keyRefHandle.Free();
            }
        }

        protected override bool ReleaseHandle()
        {
            if (IsInvalid)
            {
                return false;
            }

            unsafe
            {
                SetHandle(IntPtr.Zero);
            }
            return true;
        }
    }
}
