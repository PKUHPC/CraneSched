set(CRANE_SUPERVISOR_TEST_SUPPORT
    ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor/CranedClient.cpp
    ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor/CforedClient.cpp
    ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor/CrashLogHandler.cpp
    ${PROJECT_SOURCE_DIR}/src/Craned/Supervisor/SupervisorServer.cpp
)
set(CRANE_SUPERVISOR_TEST_LIBS
    craned_common
    Utility_CriClient
    Utility_BindFs
    Utility_Mpi
)

add_subdirectory(Container)
add_subdirectory(CraneCtld)
add_subdirectory(Craned)
add_subdirectory(Utilities)
add_subdirectory(MPI)
add_subdirectory(Misc)
# Tests are intentionally excluded from the default build.  Keep one explicit
# aggregate target so CI can build every registered unit-test executable
# without duplicating the target list in an external script.
set(CRANE_UNIT_TEST_TARGETS
    job_query_test
    vault_client_test
    crash_log_handler_test
    execution_groups_test
    task_manager_test
    job_manager_test
    oom_monitor_test
    oom_cgroup_integration_test
    embedded_db_client_test
    ctld_public_defs_test
    dedicated_resource_test
    utilities_test
    prolog_epilog_test
    plugin_client_test
    container_test
    misc_cgroup_v2_fs_test
    misc_pam_util_test
    mpi_test
)
if (CRANE_ENABLE_PMI2)
    list(APPEND CRANE_UNIT_TEST_TARGETS pmi_test)
endif ()
if (CRANE_ENABLE_PMIX)
    list(APPEND CRANE_UNIT_TEST_TARGETS pmix_test pmix_event_handler_test)
endif ()
if (TARGET misc_bpf_device_test)
    list(APPEND CRANE_UNIT_TEST_TARGETS misc_bpf_device_test)
endif ()
if (TARGET misc_tracer_manager_test)
    list(APPEND CRANE_UNIT_TEST_TARGETS misc_tracer_manager_test)
endif ()
add_custom_target(crane_unit_tests DEPENDS ${CRANE_UNIT_TEST_TARGETS})

find_package(Python3 COMPONENTS Interpreter QUIET)
if (Python3_Interpreter_FOUND)
    add_test(
        NAME import_slurm_acct_test
        COMMAND ${Python3_EXECUTABLE} -m unittest discover
                -s ${CMAKE_CURRENT_SOURCE_DIR}/scripts
                -p "test_import_slurm_acct.py"
    )
    set_tests_properties(import_slurm_acct_test PROPERTIES TIMEOUT 30)
endif ()
