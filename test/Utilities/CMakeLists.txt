include(GoogleTest)

add_executable(dedicated_resource_test
        DedicatedResourceTest.cpp)
target_link_libraries(dedicated_resource_test
        GTest::gtest
        GTest::gtest_main
        Utility_PublicHeader
        )
gtest_discover_tests(dedicated_resource_test)

add_executable(mpi_environment_test MpiEnvironmentTest.cpp)
target_link_libraries(mpi_environment_test
        GTest::gtest
        GTest::gtest_main
        Utility_Mpi)
gtest_discover_tests(mpi_environment_test)

add_executable(utilities_test
        AccountingTimeTest.cpp
        AffinityManagerTest.cpp
        UtilitiesTest.cpp)
target_link_libraries(utilities_test
        GTest::gtest
        GTest::gtest_main
        absl::strings

        Utility_PublicHeader
        )
gtest_discover_tests(utilities_test PROPERTIES TIMEOUT 15)

if (CRANE_ENABLE_PMIX)
    add_executable(pmix_test PmixTest.cpp)
    target_link_libraries(pmix_test PRIVATE GTest::gtest_main Utility_Pmix)
    target_link_options(pmix_test PRIVATE "LINKER:--wrap=PMIx_Register_event_handler")
    gtest_discover_tests(pmix_test PROPERTIES TIMEOUT 15)
endif ()

add_executable(prolog_epilog_test PrologEpilogTest.cpp)
target_link_libraries(prolog_epilog_test
        GTest::gtest_main
        Utility_PrologEpilogExecutor)
gtest_discover_tests(prolog_epilog_test PROPERTIES TIMEOUT 15)
