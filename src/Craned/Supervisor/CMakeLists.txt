add_executable(csupervisor
        CranedClient.cpp
        CranedClient.h
        CforedClient.cpp
        CforedClient.h
        CrashLogHandler.cpp
        CrashLogHandler.h
        SupervisorServer.h
        SupervisorServer.cpp
        Supervisor.cpp
        TaskManager.cpp
        TaskManager.h
)

crane_enable_ipo(csupervisor)

# Link with the common static library
target_link_libraries(csupervisor
    PRIVATE
        craned_common
        Utility_CriClient
        Utility_BindFs
        crane_tracer
        Utility_Mpi
)
