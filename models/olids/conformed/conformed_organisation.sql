{{
    config(
        secure=true,
        alias='organisation')
}}

/*
Conformed ORGANISATION reference view.
Not publisher-filtered: the feed does not attribute organisation records to
a publisher. EMIS rows only while the pipeline is NCL-scoped: TPP adds a
second row per ODS code (different id, no type or parent) that would
displace the EMIS row in latest-row-per-code lookups.
*/

SELECT
    src.id,
    src.lds_source_record_id,
    src.organisation_code,
    src.assigning_authority_code,
    src.name,
    src.type_description,
    src.primary_location_type_source_concept_id,
    src.postcode,
    src.parent_organisation_id,
    src.open_date,
    src.close_date,
    src.is_obsolete,
    src.lds_is_deleted,
    src.source_extraction_date,
    src.lds_source_dataset,
    src.lds_transform_datetime
FROM {{ ref('landing_organisation') }} AS src
WHERE src.lds_source_dataset = 'PRIMARY CARE EMIS'
