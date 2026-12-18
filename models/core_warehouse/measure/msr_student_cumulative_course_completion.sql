{%- set transcript_source = var('edu:course:cumulatives_source', 'fct_course_transcripts') -%}
{%- set metadata_fields = var('edu:course:completion_metadata_fields', []) -%}

with course_transcripts as (
    select * from {{ ref(transcript_source) }}
),

dim_course as (
    select * from {{ ref('dim_course') }}
),

final as (

    select
        course_transcripts.k_student_xyear,
        course_transcripts.tenant_code,
        dim_course.course_code,
        max(course_transcripts.school_year) as completed_school_year,
        -- metadata from the latest completion year
        max_by(course_transcripts.k_course, course_transcripts.school_year) as k_course__completed_year,
        max_by(dim_course.course_title, course_transcripts.school_year) as course_title__completed_year
        {%- for field in metadata_fields %},
        max_by(dim_course.{{ field }}, course_transcripts.school_year) as {{ field }}__completed_year
        {%- endfor %}
    from course_transcripts
    join dim_course
        on course_transcripts.k_course = dim_course.k_course
    -- Count full credit earned as course completion
    where course_transcripts.earned_credits >= course_transcripts.attempted_credits
    group by 1, 2, 3

)

select * from final
