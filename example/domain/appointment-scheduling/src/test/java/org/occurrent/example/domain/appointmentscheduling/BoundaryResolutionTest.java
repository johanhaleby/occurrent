/*
 * Copyright 2026 Johan Haleby
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *        http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.occurrent.example.domain.appointmentscheduling;

import org.junit.jupiter.api.DisplayNameGeneration;
import org.junit.jupiter.api.DisplayNameGenerator.ReplaceUnderscores;
import org.junit.jupiter.api.Test;
import org.occurrent.application.converter.CloudEventConverter;
import org.occurrent.eventstore.api.dcb.DcbCriteria;
import org.occurrent.example.domain.appointmentscheduling.event.DomainEvent;
import org.occurrent.example.domain.appointmentscheduling.model.Clinician;
import org.occurrent.example.domain.appointmentscheduling.model.Commands.DefineSlot;
import org.occurrent.example.domain.appointmentscheduling.model.Commands.RegisterClinician;
import org.occurrent.example.domain.appointmentscheduling.model.Commands.RegisterPatient;
import org.occurrent.example.domain.appointmentscheduling.model.Patient;
import org.occurrent.example.domain.appointmentscheduling.model.Slot;
import org.occurrent.example.domain.appointmentscheduling.model.Tags;

import java.time.OffsetDateTime;
import java.util.UUID;

import static java.time.ZoneOffset.UTC;
import static org.assertj.core.api.Assertions.assertThat;

@DisplayNameGeneration(ReplaceUnderscores.class)
class BoundaryResolutionTest {

    private final CloudEventConverter<DomainEvent> converter = Bootstrap.cloudEventConverter();

    @Test
    void clinician_boundary_resolves_to_the_clinician_registered_type_tagged_with_the_clinician() {
        UUID clinicianId = UUID.randomUUID();

        DcbCriteria criteria = Clinician.boundary(new RegisterClinician(clinicianId, "Dr Who")).toCriteria(converter::getCloudEventType);

        assertThat(criteria).isEqualTo(DcbCriteria.type("ClinicianRegistered").tags(Tags.clinician(clinicianId)));
    }

    @Test
    void patient_boundary_resolves_to_the_patient_registered_type_tagged_with_the_patient() {
        UUID patientId = UUID.randomUUID();

        DcbCriteria criteria = Patient.boundary(new RegisterPatient(patientId, "Jane", 2)).toCriteria(converter::getCloudEventType);

        assertThat(criteria).isEqualTo(DcbCriteria.type("PatientRegistered").tags(Tags.patient(patientId)));
    }

    @Test
    void slot_boundary_resolves_to_the_slot_defined_type_tagged_with_the_slot() {
        UUID slotId = UUID.randomUUID();

        DcbCriteria criteria = Slot.boundary(new DefineSlot(slotId, OffsetDateTime.now(UTC))).toCriteria(converter::getCloudEventType);

        assertThat(criteria).isEqualTo(DcbCriteria.type("SlotDefined").tags(Tags.slot(slotId)));
    }
}
