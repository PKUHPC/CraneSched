add_library(Utility_MpiControl StepControlClient.cpp EndpointRendezvous.cpp)
target_include_directories(Utility_MpiControl PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(Utility_MpiControl PUBLIC Utility_PublicHeader crane_proto_lib)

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
target_include_directories(Utility_Pmix
        PUBLIC ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/Pmix)
target_link_libraries(Utility_Pmix PUBLIC Utility_MpiControl concurrentqueue spdlog::spdlog crane_proto_lib fmt::fmt Utility_PublicHeader phmap uvw)
if (CRANE_ENABLE_PMIX)
    target_compile_definitions(Utility_Pmix PUBLIC HAVE_PMIX)
    target_link_libraries(Utility_Pmix PUBLIC PMIx::pmix)
endif ()
if (CRANE_ENABLE_UCX)
    target_compile_definitions(Utility_Pmix PUBLIC HAVE_UCX)
    target_link_libraries(Utility_Pmix PUBLIC PkgConfig::UCX)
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

add_library(Utility_Mpi Runtime.cpp)
target_include_directories(Utility_Mpi PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(Utility_Mpi PUBLIC Utility_Pmix Utility_MpiControl)
if (CRANE_ENABLE_PMI2)
    target_compile_definitions(Utility_Mpi PRIVATE HAVE_PMI2)
    target_link_libraries(Utility_Mpi PUBLIC Utility_Pmi)
endif ()
