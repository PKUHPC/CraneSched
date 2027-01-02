include(GoogleTest)

add_executable(dedicated_resource_test
        DedicatedResourceTest.cpp)
target_link_libraries(dedicated_resource_test
        GTest::gtest
        GTest::gtest_main
        Utility_PublicHeader
        )
gtest_discover_tests(dedicated_resource_test)


add_executable(utilities_test
        AccountingTimeTest.cpp
        AffinityManagerTest.cpp
        SharedResourceTest.cpp
        UtilitiesTest.cpp)
target_link_libraries(utilities_test
        GTest::gtest
        GTest::gtest_main
        absl::strings

        Utility_PublicHeader
        )
gtest_discover_tests(utilities_test PROPERTIES TIMEOUT 15)

add_executable(prolog_epilog_test PrologEpilogTest.cpp)
target_link_libraries(prolog_epilog_test
        GTest::gtest_main
        Utility_PrologEpilogExecutor)
gtest_discover_tests(prolog_epilog_test PROPERTIES TIMEOUT 15)

add_executable(plugin_client_test PluginClientTest.cpp)
target_link_libraries(plugin_client_test
        GTest::gtest_main
        Utility_PluginClient
        grpc++)
gtest_discover_tests(plugin_client_test PROPERTIES TIMEOUT 15)
