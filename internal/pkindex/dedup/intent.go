// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package dedup

import (
	"time"
)

func (i *WriteIntent) CompanionDeletePKs() []PK {
	return i.companionDeletePKs
}

func (i *WriteIntent) LockWait() time.Duration {
	return i.lockWait
}

func (i *WriteIntent) Appended(tt uint64) {
	i.resolve()
	if i.write != nil {
		i.d.inflight.commit(i.write, tt)
	}
}

func (i *WriteIntent) NotAppended() {
	i.resolve()
	if i.write != nil {
		i.d.inflight.abort(i.write)
	}
}

func (i *WriteIntent) InDoubt(tt uint64) {
	i.resolve()
	if tt == 0 {
		panic("primary key index intent marked in doubt without a time tick")
	}
	if i.write != nil {
		i.d.inflight.markInDoubt(i.write, tt)
	}
}

// resolve ends the intent: it may be resolved once.
func (i *WriteIntent) resolve() {
	if i.resolved {
		panic("primary key index write intent is resolved more than once")
	}
	i.resolved = true
}
