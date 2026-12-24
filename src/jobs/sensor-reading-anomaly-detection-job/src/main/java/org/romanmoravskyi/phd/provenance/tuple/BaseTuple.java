/*
 * Copyright 2026 Roman Moravskyi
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
 *
 * Derived from Ananke/GeneaLog (https://github.com/dmpalyvos/ananke), Apache License 2.0; modified.
 */
package org.romanmoravskyi.phd.provenance.tuple;

import lombok.*;
import org.romanmoravskyi.phd.provenance.ProvenanceLevel;

import java.util.Objects;

@Setter
@Getter
@NoArgsConstructor
@AllArgsConstructor
@ToString
public class BaseTuple implements TimestampedTuple {

    protected long timestamp;
    protected long stimulus;
    protected String key;
    protected ProvenanceLevel provenanceLevel;

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }

        if (o == null || getClass() != o.getClass()) {
            return false;
        }

        BaseTuple baseTuple = (BaseTuple) o;

        return timestamp == baseTuple.getTimestamp()
                && stimulus == baseTuple.getStimulus()
                && Objects.equals(key, baseTuple.getKey());
    }

    @Override
    public int hashCode() {
        return Objects.hash(timestamp, stimulus, key);
    }
}
