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

import org.romanmoravskyi.phd.provenance.ProvenanceLevel;
import org.romanmoravskyi.phd.provenance.model.UrdData;

import java.util.Collection;

public interface UrdTuple extends TimestampedUIDTuple {

    ProvenanceLevel getProvenanceLevel();

    void setProvenanceLevel(ProvenanceLevel provenanceLevel);

    void initUrd(UrdTupleType urdTupleType);

    UrdData getUrdData();

    default UrdTuple getU1() {
        return this.getUrdData().getU1();
    }

    default void setU1(UrdTuple u1) {
        this.getUrdData().setU1(u1);
    }

    default UrdTuple getU2() {
        return this.getUrdData().getU2();
    }

    default void setU2(UrdTuple u2) {
        this.getUrdData().setU2(u2);
    }

    default UrdTuple getNext() {
        return this.getUrdData().getNext();
    }

    default void setNext(UrdTuple next) {
        this.getUrdData().setNext(next);
    }

    default boolean trySetNext(UrdTuple expect, UrdTuple next) {
        return this.getUrdData().trySetNext(expect, next);
    }

    default void stopSerializingProvenance() {
        switch (this.getTupleType()) {
            case MAP:
            case AGGREGATE:
            case JOIN:
            case REMOTE:
                this.getUrdData().setTupleType(UrdTupleType.META_SINK);
            default:
        }
    }

    default UrdTupleType getTupleType() {
        return this.getUrdData().getTupleType();
    }

    default long getUID() {
        return this.getUrdData().getUid();
    }

    default void setUID(long uid) {
        this.getUrdData().setUid(uid);
    }

    default Collection<TimestampedUIDTuple> getProvenance() {
        return this.getUrdData().getProvenance();
    }
}
