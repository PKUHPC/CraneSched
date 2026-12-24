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

#include "JobScheduler.h"
#include "crane/PrologEpilogExecutor.h"

namespace Ctld {

// This test target does not link JobScheduler.cpp, and g_job_scheduler remains
// null. The inline global unique_ptr still requires the destructor symbol.
JobScheduler::~JobScheduler() = default;

// CranedMetaContainer.cpp is not linked either. GetStepToD() only reads the
// node map of the container, and g_meta_container remains null.
CranedMetaContainer::~CranedMetaContainer() = default;

CranedMetaContainer::CranedMetaMapConstPtr
CranedMetaContainer::GetCranedMetaMapConstPtr() {
  return craned_meta_map_.GetMapConstSharedPtr();
}

}  // namespace Ctld
