{{
    config(
        materialized='table',
        alias='person')
}}

/*
Conformed PERSON view.

Driven from the patient-person bridge, not the source PERSON feed: the feed is
missing ~830k persons that appear on PATIENT rows. Every bridged person gets a
row; the feed record supplies pseudonymised attributes when present, otherwise
they are NULL (gender and clinical_system fall back to the patient record).
TPP-sourced person records: since the TPP release, ~105k NCL persons resolve
only to a TPP record that replaced their PDS row. Its identity and vital-status
fields agree with PDS for 99.5%+ and are kept. Registration, address and PDS
service fields are NULLed while the pipeline is NCL-scoped: practice and postcode
mostly carry NWL values, the rest are empty on TPP rows. Gender falls back to the
patient record.
*/

WITH feed AS (
    SELECT
        src.*,
        src.lds_source_dataset = 'PRIMARY CARE TPP' AS is_tpp
    FROM {{ ref('landing_person') }} AS src
    WHERE src.lds_source_dataset IN (
        'PRIMARY CARE EMIS',
        'Personal Demographics Service (PDS)',
        'PRIMARY CARE TPP'
    )
),

person_spine AS (
    SELECT DISTINCT
        person_id,
        person_uuid
    FROM {{ ref('conformed_patient_person') }}
    WHERE person_id IS NOT NULL AND person_uuid IS NOT NULL
),

gender_fallback AS (
    SELECT
        pp.person_uuid,
        c.display AS gender,
        pat.clinical_system
    FROM {{ ref('conformed_patient_person') }} AS pp
    INNER JOIN {{ ref('conformed_patient') }} AS pat
        ON pp.patient_id = pat.id
    LEFT JOIN {{ ref('conformed_concept') }} AS c
        ON pat.gender_source_concept_id = c.concept_id
    -- patient id breaks ties so gender does not flip between builds
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY pp.person_uuid
        ORDER BY pat.lds_transform_datetime DESC NULLS LAST, pat.id ASC
    ) = 1
)

SELECT
    spine.person_id AS id,
    spine.person_uuid,
    src.lds_source_record_id,
    src.req_nhs_number,
    src.matched_nhs_no,
    src.date_of_birth,
    src.date_of_birth_year,
    src.date_of_birth_month,
    src.date_of_birth_precision,
    src.date_of_death,
    src.date_of_death_year,
    src.date_of_death_month,
    src.date_of_death_precision,
    src.death_notification_status,
    -- registration, address and PDS service fields: not taken from TPP rows
    IFF(src.is_tpp, NULL, src.postcode) AS postcode,
    IFF(src.is_tpp, NULL, src.preferred_contact_method) AS preferred_contact_method,
    IFF(src.is_tpp, NULL, src.nominated_pharmacy) AS nominated_pharmacy,
    IFF(src.is_tpp, NULL, src.dispensing_doctor) AS dispensing_doctor,
    IFF(src.is_tpp, NULL, src.medical_appliance_supplier) AS medical_appliance_supplier,
    IFF(src.is_tpp, NULL, src.gp_practice_code) AS gp_practice_code,
    IFF(src.is_tpp, NULL, src.gp_registration_date) AS gp_registration_date,
    IFF(src.is_tpp, NULL, src.nhais_posting_id) AS nhais_posting_id,
    src.is_patient_flagged_sensitive,
    src.is_latest_for_person,
    IFF(src.is_tpp, NULL, src.error_success_code) AS error_success_code,
    -- from the patient record backing this person row
    gf.clinical_system,
    src.source_extraction_date,
    src.lds_transform_datetime,
    COALESCE(src.lds_is_deleted, FALSE) AS lds_is_deleted,
    COALESCE(IFF(src.is_tpp, NULL, src.gender), gf.gender) AS gender
FROM person_spine AS spine
LEFT JOIN feed AS src
    ON spine.person_uuid = src.id
LEFT JOIN gender_fallback AS gf
    ON spine.person_uuid = gf.person_uuid
-- identity resolution can map several source person records to one person_id;
-- the person table carries one canonical row per person: EMIS/PDS records before
-- TPP ones, then latest record wins
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY spine.person_id
    ORDER BY
        src.is_tpp ASC NULLS LAST,
        src.lds_transform_datetime DESC NULLS LAST,
        spine.person_uuid ASC
) = 1
