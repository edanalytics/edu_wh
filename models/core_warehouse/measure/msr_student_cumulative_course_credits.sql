{# Running totals of msr_student_annual_course_credits: credits earned per student x school year x
   subject, accumulated forward. The breakdown (edu:course:credit_dimensions) and what counts as a
   credit are defined there, so the annual and cumulative views cannot disagree. #}
{%- set transcript_source = var('edu:course:cumulatives_source', 'fct_course_transcripts') -%}

with fct_course_transcripts as (
    select * from {{ ref(transcript_source) }}
),

annual_credits as (
    select * from {{ ref('msr_student_annual_course_credits') }}
),

-- student x year x subject rows from first year in that subject onward,
-- so cumulative credits propagate forward into years with no new courses
spine as (

    select sy.k_student_xyear, sy.tenant_code, sy.school_year, sd.subject_type, sd.course_subject
    from (
        select distinct k_student_xyear, tenant_code, school_year
        from fct_course_transcripts
    ) as sy
    join (
        select k_student_xyear, tenant_code, subject_type, course_subject, min(school_year) as first_school_year
        from annual_credits
        group by 1, 2, 3, 4
    ) as sd
        on  sy.k_student_xyear = sd.k_student_xyear
        and sy.tenant_code     = sd.tenant_code
        and sy.school_year    >= sd.first_school_year

),

final as (

    select
        spine.k_student_xyear,
        spine.tenant_code,
        spine.school_year,
        spine.subject_type,
        spine.course_subject,
        sum(coalesce(ac.credits_earned, 0)) over (
            partition by spine.k_student_xyear, spine.subject_type, spine.course_subject
            order by spine.school_year
            rows between unbounded preceding and current row
        ) as cumulative_credits
    from spine
    left join annual_credits as ac
        on  spine.k_student_xyear = ac.k_student_xyear
        and spine.tenant_code     = ac.tenant_code
        and spine.school_year     = ac.school_year
        and spine.subject_type    = ac.subject_type
        and spine.course_subject  = ac.course_subject

)

select * from final
