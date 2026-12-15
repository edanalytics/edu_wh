{# Credits earned per student x school year x subject: the year's own credits, not a running total.
   msr_student_cumulative_course_credits accumulates these, so the two models always agree on
   what counts as a credit.

   A row exists only for a year the student earned credits of that subject_type x course_subject.
   That is the point of the grain: a consumer can sum any window of years, e.g. "honors credits
   earned in the current and previous school year", which a running total cannot give without
   the totals for both ends of the window.

   edu:course:credit_dimensions defines the subject_type x course_subject breakdown. Each key
   becomes a subject_type value. Two forms:
     bare key (null value)  -> groups all passing transcripts by dim_course.<key>
     {field, filter}        -> groups transcripts matching `filter` by dim_course.<field>, named by the key
   Extend with partner-specific dim_course fields or transcript-level cuts (e.g. honors, CTE). #}
{%- set credit_dimensions = var('edu:course:credit_dimensions', {'academic_subject': none}) -%}
{%- set transcript_source = var('edu:course:cumulatives_source', 'fct_course_transcripts') -%}

with fct_course_transcripts as (
    select * from {{ ref(transcript_source) }}
),

dim_course as (
    select * from {{ ref('dim_course') }}
),

-- each credit_dimension produces a union block; filtered dimensions (those with `filter`)
-- appear as additional subject_type values rather than cross-cut columns.
annual_credits as (

    {% for dim_name, dim_config in credit_dimensions.items() %}
    {% set field = (dim_config or {}).get('field', 'dim_course.' + dim_name) %}
    {% set filter_expr = (dim_config or {}).get('filter', none) %}

    select
        fct_course_transcripts.k_student_xyear,
        fct_course_transcripts.tenant_code,
        fct_course_transcripts.school_year,
        '{{ dim_name }}' as subject_type,
        -- grouping() = 1 on rollup rows; distinguishes them from courses with a genuine NULL subject
        {# TODO: decide if 'subject' is correct naming, or if we should broaden to credits_agg_type? #}
        iff(
            grouping({{ field }}) = 0,
            coalesce({{ field }}, 'Unknown Subject'),
            'All Subjects'
        ) as course_subject,
        sum(fct_course_transcripts.earned_credits) as credits_earned
    from fct_course_transcripts
    join dim_course
        on fct_course_transcripts.k_course = dim_course.k_course
    {% if filter_expr %}where {{ filter_expr }}{% endif %}
    group by grouping sets (
        (
            fct_course_transcripts.k_student_xyear,
            fct_course_transcripts.tenant_code,
            fct_course_transcripts.school_year,
            {{ field }}
        ),
        (
            fct_course_transcripts.k_student_xyear,
            fct_course_transcripts.tenant_code,
            fct_course_transcripts.school_year
        )
    )

    {% if not loop.last %}union all{% endif %}

    {% endfor %}

)

select * from annual_credits
