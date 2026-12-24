/**
 * Copyright (c) 2026 Peking University and Peking University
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

#include <memory>

#include "Runtime.h"

namespace mpi {

// Dynamically loads libcrane_mpi_pmix.so on demand and returns an mpi::Runtime
// backed by the PMIx plugin. Returns nullptr if PMIx support is not compiled
// in or the plugin cannot be found or loaded.
std::unique_ptr<Runtime> CreatePmixRuntime();

}  // namespace mpi
