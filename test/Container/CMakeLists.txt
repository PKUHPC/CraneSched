include(GoogleTest)

# Container unit tests spanning CriClient and supervisor Pod/container logic.
add_executable(container_test
        BindFsTest.cpp
        ContainerTaskTest.cpp
        CriClientTest.cpp
        ${CRANE_SUPERVISOR_TEST_SUPPORT})
target_include_directories(container_test PRIVATE
        ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor)
target_link_libraries(container_test PRIVATE
        GTest::gtest
        GTest::gtest_main
        ${CRANE_SUPERVISOR_TEST_LIBS})
gtest_discover_tests(container_test PROPERTIES TIMEOUT 15)
