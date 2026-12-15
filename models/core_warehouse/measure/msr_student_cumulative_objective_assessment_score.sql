{# The objective-assessment counterpart of msr_student_cumulative_assessment_score, in the same long
   shape: one row per student x year x assessment x objective assessment x score_name, holding the
   best score to date.

   edu:assessment:objective_assessment_identifiers limits which assessments' objectives are included;
   empty = all. Objective results are numerous and few are ever compared against, so an implementation
   evaluating some (e.g. STAMP 4S's Reading/Writing/Listening/Speaking) should list them.

   edu:assessment:score_names, edu:assessment:label_score_names and
   edu:assessment:label_assessment_filter mean what they do in msr_student_cumulative_assessment_score:
   a numeric value reduces to the max in best_score, and a label value (for the label score names and
   assessments the filter admits) is kept as score_label, one row per label reached, from the first
   year reached, with best_score null.

   A row exists for each year the student has results for the objective, carrying the best to date;
   years with no new results have no row. Downstream consumers that need a value in every later year
   carry the latest row forward themselves. #}
{% set score_names = var('edu:assessment:score_names', ['scale_score', 'performance_level']) %}
{% set label_score_names = var('edu:assessment:label_score_names', []) %}
{% set label_assessment_filter = var('edu:assessment:label_assessment_filter', 'true') %}
{% set objective_assessment_identifiers = var('edu:assessment:objective_assessment_identifiers', []) %}

with fct_student_objective_assessment as (
    select * from {{ ref('fct_student_objective_assessment') }}
),

dim_assessment as (
    select * from {{ ref('dim_assessment') }}
),

dim_objective_assessment as (
    select * from {{ ref('dim_objective_assessment') }}
),

objective_results as (

    select
        fct_student_objective_assessment.k_student_xyear,
        fct_student_objective_assessment.tenant_code,
        fct_student_objective_assessment.school_year,
        dim_assessment.assessment_identifier,
        dim_objective_assessment.objective_assessment_identification_code,
        dim_objective_assessment.k_objective_assessment,
        {% for score_name in score_names %}
        fct_student_objective_assessment.{{ score_name }},
        {% endfor %}
        ({{ label_assessment_filter }}) as is_label_assessment

    from fct_student_objective_assessment

    join dim_assessment
        on fct_student_objective_assessment.k_assessment = dim_assessment.k_assessment

    join dim_objective_assessment
        on fct_student_objective_assessment.k_objective_assessment = dim_objective_assessment.k_objective_assessment

    {% if objective_assessment_identifiers | length > 0 %}
    where dim_assessment.assessment_identifier in (
        {%- for assessment_identifier in objective_assessment_identifiers %}
        '{{ assessment_identifier }}'{% if not loop.last %},{% endif %}
        {%- endfor %}
    )
    {% endif %}

),

-- best numeric score per student x year x objective x score_name. scale_score and performance_level
-- are varchar; compared as numbers, or '9' outranks '10' and '900' outranks '1600'
annual_best as (

    {% for score_name in score_names %}
    select
        k_student_xyear,
        tenant_code,
        school_year,
        assessment_identifier,
        objective_assessment_identification_code,
        max_by(k_objective_assessment, try_to_double({{ score_name }})) as k_objective_assessment,
        '{{ score_name }}' as score_name,
        max(try_to_double({{ score_name }})) as best_score
    from objective_results
    group by 1, 2, 3, 4, 5, score_name

    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

-- the best to date, in each year the student has results for the objective
cumulative_best as (

    select
        k_student_xyear,
        tenant_code,
        school_year,
        assessment_identifier,
        objective_assessment_identification_code,
        -- the objective assessment the latest year's best came from
        last_value(k_objective_assessment ignore nulls) over (
            partition by k_student_xyear, tenant_code, assessment_identifier, objective_assessment_identification_code, score_name
            order by school_year
            rows between unbounded preceding and current row
        ) as k_objective_assessment,
        score_name,
        max(best_score) over (
            partition by k_student_xyear, tenant_code, assessment_identifier, objective_assessment_identification_code, score_name
            order by school_year
            rows between unbounded preceding and current row
        )::varchar as best_score,
        cast(null as varchar) as score_label
    from annual_best

)

{% if label_score_names | length > 0 %}
-- the labels each student has reached per objective x score_name, in the first year reached
,
labels as (

    {% for score_name in label_score_names %}
    select
        k_student_xyear,
        tenant_code,
        min(school_year) as school_year,
        assessment_identifier,
        objective_assessment_identification_code,
        min_by(k_objective_assessment, school_year) as k_objective_assessment,
        '{{ score_name }}' as score_name,
        cast(null as varchar) as best_score,
        trim({{ score_name }}) as score_label
    from objective_results
    where is_label_assessment
        and try_to_double({{ score_name }}) is null
        and nullif(trim({{ score_name }}), '') is not null
    group by k_student_xyear, tenant_code, assessment_identifier, objective_assessment_identification_code, score_label

    {% if not loop.last %}union all{% endif %}
    {% endfor %}

)

select * from cumulative_best
union all
select * from labels
{% else %}
select * from cumulative_best
{% endif %}
