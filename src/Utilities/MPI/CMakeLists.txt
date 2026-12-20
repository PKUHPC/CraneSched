add_library(Utility_MpiControl StepControlClient.cpp EndpointRendezvous.cpp)
set_target_properties(Utility_MpiControl PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(Utility_MpiControl PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(Utility_MpiControl PUBLIC Utility_PublicHeader crane_proto_lib)

if (CRANE_ENABLE_PMIX)
    add_library(Utility_Pmix
            Pmix/Callbacks.cpp
            Pmix/Collective/CollectiveManager.cpp
            Pmix/Collective/ReverseTree.cpp
            Pmix/Collective/RingCollective.cpp
            Pmix/Collective/TreeCollective.cpp
            Pmix/ModexManager.cpp
            Pmix/Server.cpp
            Pmix/Namespace.cpp
            Pmix/Transport/PmixGrpcClient.cpp
            Pmix/Transport/PmixGrpcServer.cpp
            Pmix/Transport/PmixUcxClient.cpp
            Pmix/Transport/PmixUcxServer.cpp
    )
    set_target_properties(Utility_Pmix PROPERTIES POSITION_INDEPENDENT_CODE ON)
    target_include_directories(Utility_Pmix
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/Pmix)
    target_link_libraries(Utility_Pmix PUBLIC Utility_MpiControl concurrentqueue spdlog::spdlog crane_proto_lib fmt::fmt Utility_PublicHeader phmap uvw)
    target_compile_definitions(Utility_Pmix PUBLIC HAVE_PMIX)
    target_link_libraries(Utility_Pmix PUBLIC PMIx::pmix)
    if (CRANE_ENABLE_UCX)
        target_compile_definitions(Utility_Pmix PUBLIC HAVE_UCX)
        target_link_libraries(Utility_Pmix PUBLIC PkgConfig::UCX)
    endif ()

    # Build the PMIx runtime backend as a dynamically loaded plugin so
    # csupervisor has zero DT_NEEDED dependency on libpmix.so / libucp.so and
    # only loads PMIx for steps that explicitly request --mpi=pmix.
    add_library(crane_mpi_pmix SHARED Pmix/Plugin.cpp)
    set_target_properties(crane_mpi_pmix PROPERTIES
            OUTPUT_NAME crane_mpi_pmix
            POSITION_INDEPENDENT_CODE ON
            CXX_VISIBILITY_PRESET hidden
            VISIBILITY_INLINES_HIDDEN ON
    )
    target_link_libraries(crane_mpi_pmix PRIVATE Utility_Pmix)
    if (CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        target_link_options(crane_mpi_pmix PRIVATE
                "LINKER:--version-script=${CMAKE_CURRENT_SOURCE_DIR}/Pmix/plugin-exports.map"
                "LINKER:--exclude-libs,ALL")
        if (NOT CRANE_ADDRESS_SANITIZER AND NOT CRANE_THREAD_SANITIZER)
            target_link_options(crane_mpi_pmix PRIVATE "LINKER:--no-undefined")
        endif ()
    endif ()
    install(TARGETS crane_mpi_pmix
            LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}/crane/mpi
            COMPONENT cranedc)
endif ()

if (CRANE_ENABLE_PMI2)
    add_library(crane_pmi_wire STATIC PMI/Codec.cpp)
    set_target_properties(crane_pmi_wire PROPERTIES POSITION_INDEPENDENT_CODE ON)
    target_include_directories(crane_pmi_wire PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})

    add_library(Utility_Pmi
            PMI/Server.cpp
            PMI/ServerProtocol.cpp
            PMI/ServerCollective.cpp
    )
    target_include_directories(Utility_Pmi PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(Utility_Pmi PUBLIC Utility_MpiControl Utility_PublicHeader crane_proto_lib fmt::fmt crane_pmi_wire)
    add_subdirectory(PMI/Client)
endif ()

add_library(Utility_Mpi Runtime.cpp PmixPluginLoader.cpp)
target_include_directories(Utility_Mpi PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(Utility_Mpi PUBLIC Utility_MpiControl Utility_PublicHeader crane_proto_lib ${CMAKE_DL_LIBS})
if (CRANE_ENABLE_PMIX)
    target_compile_definitions(Utility_Mpi PRIVATE
            HAVE_PMIX
            CRANE_PMIX_PLUGIN_LIBDIR="${CMAKE_INSTALL_LIBDIR}"
            CRANE_PMIX_PLUGIN_INSTALL_PATH="${CMAKE_INSTALL_FULL_LIBDIR}/crane/mpi/libcrane_mpi_pmix.so")
    add_dependencies(Utility_Mpi crane_mpi_pmix)
endif ()
if (CRANE_ENABLE_PMI2)
    target_compile_definitions(Utility_Mpi PRIVATE HAVE_PMI2)
    target_link_libraries(Utility_Mpi PUBLIC Utility_Pmi)
endif ()
