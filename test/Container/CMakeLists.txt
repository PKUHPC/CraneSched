include(GoogleTest)

# Container unit tests spanning CriClient and supervisor Pod/container logic.
# Add new container-focused *Test.cpp files to this target instead of creating
# per-feature executables or growing TaskManagerTest.cpp.
add_executable(container_test
        ContainerTaskTest.cpp
        CriClientTest.cpp
        ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor/CranedClient.cpp
        ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor/CforedClient.cpp
        ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor/SupervisorServer.cpp)
target_include_directories(container_test PRIVATE
        ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor)
target_link_libraries(container_test PRIVATE
        GTest::gtest
        GTest::gtest_main
        craned_common
        Utility_CriClient
        Utility_BindFs
        Utility_Pmix)
gtest_discover_tests(container_test PROPERTIES TIMEOUT 15)
