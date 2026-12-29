/**
 * Copyright (c) 2024 Peking University and Peking University
 * Changsha Institute for Computing and Digital Economy
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License as
 * published by the Free Software Foundation, either version 3 of the
 * License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Affero General Public License for more details.
 *
 * You should have received a copy of the GNU Affero General Public License
 * along with this program.  If not, see <https://www.gnu.org/licenses/>.
 */

#pragma once

#include <signal.h>

#include <array>
#include <cstdint>
#include <string_view>
#include <utility>

namespace Craned::Supervisor {

constexpr std::array<std::pair<int, const char*>, 9> kSupervisorCrashSignals = {
    {{SIGBUS, "SIGBUS"},
     {SIGSEGV, "SIGSEGV"},
     {SIGABRT, "SIGABRT"},
     {SIGFPE, "SIGFPE"},
     {SIGILL, "SIGILL"},
     {SIGTRAP, "SIGTRAP"},
     {SIGSYS, "SIGSYS"},
     {SIGXCPU, "SIGXCPU"},
     {SIGXFSZ, "SIGXFSZ"}}};

// Pre-store crash-log metadata in static buffers before installing signal
// handlers so fatal-signal handling performs zero heap allocation.
// Returns false if crash_log_path is empty or does not fit in PATH_MAX.
bool ConfigureCrashLog(std::string_view crash_log_path, uint32_t job_id,
                       uint32_t step_id) noexcept;

// Install backward-cpp's alternate signal stack (on the calling thread) and
// wrap kSupervisorCrashSignals with an async-signal-safe crash-log handler.
bool InstallCrashLogHandlers();

// Reset all tracked fatal crash signals back to SIG_DFL in forked children.
void ResetCrashSignalsToDefault() noexcept;

}  // namespace Craned::Supervisor
