add_executable(cranectld
        CtldPublicDefs.h
        CtldPublicDefs.cpp
        Account/AccountDefs.h
        Node/NodeDefs.h
        Node/NodeDefs.cpp
        Node/CranedMetaContainer.h
        Node/CranedMetaContainer.cpp
        Database/DbClient.h
        Database/DbClient.cpp
        Array.h
        Array.cpp
        JobScheduler.h
        JobScheduler.cpp
        Account/AccountManager.h
        Account/AccountManager.cpp
        Accounting/AccountMetaContainer.h
        Accounting/AccountMetaContainer.cpp
        Accounting/LicenseManager.h
        Accounting/LicenseManager.cpp
        Database/EmbeddedDbClient.cpp
        Database/EmbeddedDbClient.h
        Database/RocksDbEmbeddedStore.cpp
        Database/RocksDbEmbeddedStore.h

        Security/VaultClient.cpp
        Security/VaultClient.h

        Lua/LuaJobHandler.cpp
        Lua/LuaJobHandler.h

        RpcService/CranedKeeper.h
        RpcService/CranedKeeper.cpp
        RpcService/CtldGrpcServer.h
        RpcService/CtldGrpcServer.cpp

        CraneCtld.cpp

        CtldPreCompiledHeader.h)

crane_enable_ipo(cranectld)

# Admission must advertise the same PMIx capability as CSupervisor, without
# linking the PMIx server library into the controller.
target_compile_definitions(cranectld PRIVATE $<$<BOOL:${CRANE_ENABLE_PMIX}>:HAVE_PMIX> $<$<BOOL:${CRANE_ENABLE_PMI2}>:HAVE_PMI2>)

target_precompile_headers(cranectld PRIVATE CtldPreCompiledHeader.h)

target_include_directories(cranectld PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})

target_link_libraries(cranectld PRIVATE
        $<$<BOOL:${CRANE_USE_MIMALLOC}>:dev_mimalloc>

        spdlog::spdlog
        concurrentqueue

        Utility_PublicHeader
        Utility_MpiControl
        Utility_PasswordEntry
        Utility_PluginClient
        Utility_PrologEpilogExecutor
        $<$<BOOL:${CRANE_ENABLE_LUA}>:Utility_Lua>
        crane_tracer
        uvw

        cxxopts
        Threads::Threads

        absl::btree
        absl::synchronization
        absl::flat_hash_map

        phmap
        curl
        vault
        nlohmann_json

        crane_proto_lib

        bs_thread_pool

        yaml-cpp
        rocksdb
        mongocxx_static

        range-v3::range-v3

        Backward::Interface
)

if (CRANE_ENABLE_SCHED_ALGO_TRACE_LOG)
    target_compile_definitions(cranectld PRIVATE CRANE_ENABLE_SCHED_ALGO_TRACE_LOG)
endif ()

# Linker flag for c++ 17 filesystem library
if (CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    target_link_libraries(cranectld PRIVATE stdc++fs)
endif ()
