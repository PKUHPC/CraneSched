include(GoogleTest)

add_executable(crash_log_handler_test
        CrashLogHandlerTest.cpp
        ../../src/Craned/Supervisor/CrashLogHandler.cpp)
target_include_directories(crash_log_handler_test PRIVATE
        ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor)
target_link_libraries(crash_log_handler_test PRIVATE
        GTest::gtest
        GTest::gtest_main
        Backward::Interface
        Threads::Threads)
gtest_discover_tests(crash_log_handler_test PROPERTIES TIMEOUT 30)

add_executable(execution_groups_test ExecutionGroupsTest.cpp)
target_link_libraries(execution_groups_test
        GTest::gtest
        GTest::gtest_main
        Utility_PublicHeader
        Utility_PasswordEntry)
gtest_discover_tests(execution_groups_test)

add_executable(oom_monitor_test OomMonitorTest.cpp)
target_link_libraries(oom_monitor_test PRIVATE
        GTest::gtest GTest::gtest_main craned_common)
target_link_options(oom_monitor_test PRIVATE "LINKER:--wrap=write")
gtest_discover_tests(oom_monitor_test)

add_executable(task_manager_test
        TaskManagerTest.cpp
        CranedClientTest.cpp
        ${CRANE_SUPERVISOR_TEST_SUPPORT})
target_link_libraries(task_manager_test
        GTest::gtest
        GTest::gtest_main
        ${CRANE_SUPERVISOR_TEST_LIBS})
gtest_discover_tests(task_manager_test PROPERTIES TIMEOUT 30)

# Exercise the production completion polling, config parser and shutdown.
# The tests include JobManager.cpp and Craned.cpp; link the remaining sources.
get_target_property(job_manager_sources craned SOURCES)
list(FILTER job_manager_sources EXCLUDE REGEX "(^|/)(Craned|JobManager)\\.cpp$")
list(TRANSFORM job_manager_sources PREPEND "${PROJECT_SOURCE_DIR}/src/Craned/Core/")
get_target_property(job_manager_libraries craned LINK_LIBRARIES)
add_executable(job_manager_test
        JobManagerTest.cpp
        StepInstanceTest.cpp
        CranedConfigTest.cpp
        CtldClientShutdownTest.cpp
        ${job_manager_sources})
target_link_libraries(job_manager_test PRIVATE
        GTest::gtest GTest::gtest_main ${job_manager_libraries})
gtest_discover_tests(job_manager_test)

add_executable(oom_cgroup_integration_test
        OomCgroupIntegrationTest.cpp
        ../../src/Craned/Supervisor/TaskManager.cpp
        ${CRANE_SUPERVISOR_TEST_SUPPORT})
target_link_libraries(oom_cgroup_integration_test PRIVATE
        GTest::gtest GTest::gtest_main ${CRANE_SUPERVISOR_TEST_LIBS})
gtest_discover_tests(oom_cgroup_integration_test
        PROPERTIES LABELS "kernel" RUN_SERIAL TRUE TIMEOUT 40)

add_executable(job_manager_lifecycle_test
        JobManagerLifecycleTest.cpp
        ../../src/Craned/Core/JobManager.cpp
        ../../src/Craned/Core/StepInstance.cpp
        ../../src/Craned/Core/SupervisorStub.cpp)
target_include_directories(job_manager_lifecycle_test PRIVATE
        ../../src/Craned/Core)
target_link_libraries(job_manager_lifecycle_test
        GTest::gtest
        GTest::gtest_main
        craned_common
        Utility_CriClient)
gtest_discover_tests(job_manager_lifecycle_test PROPERTIES TIMEOUT 30)
