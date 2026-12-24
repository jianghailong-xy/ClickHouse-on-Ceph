if (USE_CLANG_TIDY)
    set (CMAKE_CXX_CLANG_TIDY "${CLANG_TIDY_PATH}")
endif ()

if (ENABLE_CLICKHOUSE_SELF_EXTRACTING)
    add_subdirectory (self-extracting-executable)
endif ()

if (USE_BINARY_HASH)
    add_subdirectory (hash-binary)
endif ()

if (OS_WINDOWS)
    # Deliberately outside `ENABLE_UTILS`: the Windows cross-build turns that off, and this is
    # the only executable coverage the port has. CI names the target explicitly.
    add_subdirectory (windows-selftest)
endif ()

if (ADD_COMPACT_SYMBOLS_SECTION)
    add_subdirectory (compact-symbols)
endif ()

if (ENABLE_RADOS)
    add_subdirectory (rados-api-test)
endif ()

# P1R.1 throwaway spike
if (ENABLE_LIBRADOS_SPIKE)
    add_subdirectory (librados-spike)
endif ()

# P1R.4: verification of the open librados items against a live cluster
if (ENABLE_RADOS_VERIFY)
    add_subdirectory (rados-verify)
endif ()

# P1.25: the load generator of the Keeper sizing measurement of the shared catalog
if (ENABLE_SCMT_KEEPER_BENCH)
    add_subdirectory (keeper-bench/scmt)
endif ()

# Not used in packages
if (ENABLE_UTILS)
    add_subdirectory (memcpy-bench)
endif ()
