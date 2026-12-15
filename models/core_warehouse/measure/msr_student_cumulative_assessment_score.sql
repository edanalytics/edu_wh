{# edu:assessment:score_names lists fct_student_assessment columns to include as score_name rows.
   edu:assessment:superscores adds computed superscore rows from objective assessment subscores.

   edu:assessment:label_score_names lists the score_names whose values may be labels rather than
   numbers -- WorkKeys NCRC levels (Bronze..Platinum), Cambridge grades (a..e). A label has no
   numeric max, so it is kept as score_label instead: one row per distinct label the student has
   reached, from the first year they reached it, with best_score null. Numeric values of the same
   score_name still reduce to the max in best_score, on a row with score_label null. Off by
   default; edu:assessment:label_assessment_filter (SQL, columns as dim_assessment.<col>) limits which
   assessments' labels are kept, since most label levels are never compared against.

   A superscore combines the best of each subscore across every test date to date, not only those
   in one school year: each subscore's best is carried forward before they are summed or averaged. #}
{% set score_names = var('edu:assessment:score_names', ['scale_score', 'performance_level']) %}
{% set label_score_names = var('edu:assessment:label_score_names', []) %}
{% set label_assessment_filter = var('edu:assessment:label_assessment_filter', 'true') %}
{% set superscores = var('edu:assessment:superscores', {}) %}
{% set superscore_pairs = [] %}
{% for assessment_id, config in superscores.items() %}
    {% for code in config.subscore_codes %}
        {% do superscore_pairs.append("('" ~ assessment_id ~ "', '" ~ code ~ "')") %}
    {% endfor %}
{% endfor %}

with fct_student_assessment as (
    select * from {{ ref('fct_student_assessment') }}
),

dim_assessment as (
    select * from {{ ref('dim_assessment') }}
),

{% if superscores | length > 0 %}
fct_student_objective_assessment as (
    select * from {{ ref('fct_student_objective_assessment') }}
),

dim_objective_assessment as (
    select * from {{ ref('dim_objective_assessment') }}
),

-- single scan of fct_student_objective_assessment filtered by all configured (assessment, subscore) pairs
best_subscores as (

    select
        fct_student_objective_assessment.k_student_xyear,
        fct_student_objective_assessment.tenant_code,
        fct_student_objective_assessment.school_year,
        fct_student_objective_assessment.k_assessment,
        dim_assessment.assessment_identifier,
        dim_objective_assessment.objective_assessment_identification_code,
        max(try_to_double(fct_student_objective_assessment.scale_score)) as max_scale_score
    from fct_student_objective_assessment
    join dim_assessment
        on fct_student_objective_assessment.k_assessment = dim_assessment.k_assessment
    join dim_objective_assessment
        on fct_student_objective_assessment.k_objective_assessment = dim_objective_assessment.k_objective_assessment
    where (dim_assessment.assessment_identifier, dim_objective_assessment.objective_assessment_identification_code) in (
        {{ superscore_pairs | join(', ') }}
    )
    group by 1, 2, 3, 4, 5, 6

),

-- each subscore's best to date, in every year the student has any subscore of the assessment, so
-- a superscore combines a best math from one year with a best reading from a later one
subscore_years as (

    select distinct k_student_xyear, tenant_code, school_year, assessment_identifier
    from best_subscores

),

subscore_first_years as (

    select
        k_student_xyear,
        tenant_code,
        assessment_identifier,
        objective_assessment_identification_code,
        min(school_year) as first_school_year
    from best_subscores
    group by 1, 2, 3, 4

),

cumulative_subscores as (

    select
        subscore_years.k_student_xyear,
        subscore_years.tenant_code,
        subscore_years.school_year,
        subscore_years.assessment_identifier,
        subscore_first_years.objective_assessment_identification_code,
        best_subscores.k_assessment,
        max(best_subscores.max_scale_score) over (
            partition by
                subscore_years.k_student_xyear,
                subscore_years.tenant_code,
                subscore_years.assessment_identifier,
                subscore_first_years.objective_assessment_identification_code
            order by subscore_years.school_year
            rows between unbounded preceding and current row
        ) as max_scale_score
    from subscore_years
    join subscore_first_years
        on  subscore_years.k_student_xyear       = subscore_first_years.k_student_xyear
        and subscore_years.tenant_code           = subscore_first_years.tenant_code
        and subscore_years.assessment_identifier = subscore_first_years.assessment_identifier
        and subscore_years.school_year          >= subscore_first_years.first_school_year
    left join best_subscores
        on  subscore_years.k_student_xyear       = best_subscores.k_student_xyear
        and subscore_years.tenant_code           = best_subscores.tenant_code
        and subscore_years.school_year           = best_subscores.school_year
        and subscore_years.assessment_identifier = best_subscores.assessment_identifier
        and subscore_first_years.objective_assessment_identification_code
            = best_subscores.objective_assessment_identification_code

),

{% endif %}

-- best score per student x year x assessment x score_name
annual_best as (

    {% for score_name in score_names %}
    select
        fct_student_assessment.k_student_xyear,
        fct_student_assessment.tenant_code,
        fct_student_assessment.school_year,
        dim_assessment.assessment_identifier,
        max_by(dim_assessment.k_assessment, try_to_double(fct_student_assessment.{{ score_name }})) as k_assessment,
        '{{ score_name }}' as score_name,
        max(try_to_double(fct_student_assessment.{{ score_name }}))::varchar as best_score
    from fct_student_assessment
    join dim_assessment
        on fct_student_assessment.k_assessment = dim_assessment.k_assessment
    group by 1, 2, 3, 4, score_name

    {% if not loop.last or superscores | length > 0 %}union all{% endif %}
    {% endfor %}

    {% for assessment_id, config in superscores.items() %}
    select
        k_student_xyear,
        tenant_code,
        school_year,
        assessment_identifier,
        max(k_assessment) as k_assessment,
        'superscore' as score_name,
        {% if config.method == 'avg_of_max' %}round(avg(max_scale_score))
        {% else %}sum(max_scale_score){% endif %}::varchar as best_score
    from cumulative_subscores
    where assessment_identifier = '{{ assessment_id }}'
    group by 1, 2, 3, 4, score_name

    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

-- student x year x assessment x score_name rows from first year onward
-- so cumulative best scores propagate forward into years with no new scores
spine as (

    select sy.k_student_xyear, sy.tenant_code, sy.school_year, sd.assessment_identifier, sd.score_name
    from (
        select distinct k_student_xyear, tenant_code, school_year
        from fct_student_assessment
    ) as sy
    join (
        select k_student_xyear, tenant_code, assessment_identifier, score_name, min(school_year) as first_school_year
        from annual_best
        group by 1, 2, 3, 4
    ) as sd
        on  sy.k_student_xyear = sd.k_student_xyear
        and sy.tenant_code     = sd.tenant_code
        and sy.school_year    >= sd.first_school_year

),

-- cumulative best scores through each year
final as (

    select
        spine.k_student_xyear,
        spine.tenant_code,
        spine.school_year,
        spine.assessment_identifier,
        last_value(ab.k_assessment ignore nulls) over (
            partition by spine.k_student_xyear, spine.assessment_identifier, spine.score_name
            order by spine.school_year
            rows between unbounded preceding and current row
        ) as k_assessment,
        spine.score_name,
        -- compared as numbers: best_score is varchar, and a string max ranks '900'
        -- above '1600'. annual_best already reduced every score to a number or null
        max(try_to_double(ab.best_score)) over (
            partition by spine.k_student_xyear, spine.assessment_identifier, spine.score_name
            order by spine.school_year
            rows between unbounded preceding and current row
        )::varchar as best_score,
        cast(null as varchar) as score_label
    from spine
    left join annual_best as ab
        on  spine.k_student_xyear       = ab.k_student_xyear
        and spine.tenant_code           = ab.tenant_code
        and spine.school_year           = ab.school_year
        and spine.assessment_identifier = ab.assessment_identifier
        and spine.score_name            = ab.score_name

)

{% if label_score_names | length > 0 %}
-- the labels each student has reached, per assessment x score_name, from the first year reached
,
label_first_years as (

    {% for score_name in label_score_names %}
    select
        fct_student_assessment.k_student_xyear,
        fct_student_assessment.tenant_code,
        dim_assessment.assessment_identifier,
        '{{ score_name }}' as score_name,
        trim(fct_student_assessment.{{ score_name }}) as score_label,
        min_by(dim_assessment.k_assessment, fct_student_assessment.school_year) as k_assessment,
        min(fct_student_assessment.school_year) as first_school_year
    from fct_student_assessment
    join dim_assessment
        on fct_student_assessment.k_assessment = dim_assessment.k_assessment
    where try_to_double(fct_student_assessment.{{ score_name }}) is null
        and nullif(trim(fct_student_assessment.{{ score_name }}), '') is not null
        and ({{ label_assessment_filter }})
    group by 1, 2, 3, 4, 5

    {% if not loop.last %}union all{% endif %}
    {% endfor %}

),

labels as (

    select
        student_years.k_student_xyear,
        student_years.tenant_code,
        student_years.school_year,
        label_first_years.assessment_identifier,
        label_first_years.k_assessment,
        label_first_years.score_name,
        cast(null as varchar) as best_score,
        label_first_years.score_label
    from (
        select distinct k_student_xyear, tenant_code, school_year
        from fct_student_assessment
    ) as student_years
    join label_first_years
        on  student_years.k_student_xyear = label_first_years.k_student_xyear
        and student_years.tenant_code     = label_first_years.tenant_code
        and student_years.school_year    >= label_first_years.first_school_year

)

select * from final
union all
select * from labels
{% else %}
select * from final
{% endif %}
