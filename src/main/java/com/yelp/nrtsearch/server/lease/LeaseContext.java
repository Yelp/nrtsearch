/*
 * Copyright 2026 Yelp Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.yelp.nrtsearch.server.lease;

import com.yelp.nrtsearch.server.config.NrtsearchConfig;

/**
 * What a lease store gets when it creates a lease.
 *
 * @param configuration server configuration, including {@link
 *     NrtsearchConfig#getHighAvailabilityConfig()}
 * @param self identity of this process
 */
public record LeaseContext(NrtsearchConfig configuration, LeaseHolder self) {}
