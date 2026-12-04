-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

-- Education-to-Workforce (E-W) consistent attendance indicator, one row per student, school and school year.
-- https://educationtoworkforce.org/indicators/consistent-attendance
-- The thresholds are a national standard, so they are fixed here and not set by vars.
-- Records enrolled 30 school days or fewer get null flags, so they leave both the numerator and the denominator.

{{
  config(
    post_hook=[
        "alter table {{ this }} alter column k_student set not null",
        "alter table {{ this }} alter column k_school set not null",
        "alter table {{ this }} alter column school_year set not null",
        "alter table {{ this }} add primary key (k_student, k_school, school_year)",
        "alter table {{ this }} add constraint fk_{{ this.name }}_student foreign key (k_student) references {{ ref('dim_student') }}",
        "alter table {{ this }} add constraint fk_{{ this.name }}_school foreign key (k_school) references {{ ref('dim_school') }}",
    ]
  )
}}

{% set min_days_enrolled = 30 %}
{% set consistent_threshold = 90 %}
{% set satisfactory_threshold = 95 %}

with cumulative_attendance as (
    select * from {{ ref('msr_student_cumulative_attendance') }}
),
ewf_rates as (
    select
        k_student,
        k_student_xyear,
        k_school,
        school_year,
        tenant_code,
        days_enrolled,
        days_attended,
        days_enrolled > {{ min_days_enrolled }} as meets_ewf_enrollment_threshold,
        -- This rate is unrounded, so a record just above a cut point is not rounded down onto it.
        100 * days_attended / nullif(days_enrolled, 0) as ewf_attendance_rate
    from cumulative_attendance
),
ewf_flags as (
    select
        ewf_rates.*,
        case when meets_ewf_enrollment_threshold
            then ewf_attendance_rate > {{ consistent_threshold }}
        end as is_consistent_attendance,
        case when meets_ewf_enrollment_threshold
            then ewf_attendance_rate > {{ satisfactory_threshold }}
        end as is_satisfactory_attendance,
        case when meets_ewf_enrollment_threshold
            then ewf_attendance_rate > {{ consistent_threshold }} and ewf_attendance_rate <= {{ satisfactory_threshold }}
        end as is_at_risk_attendance,
        case
            when not meets_ewf_enrollment_threshold then null
            when ewf_attendance_rate > {{ satisfactory_threshold }} then 'Satisfactory'
            when ewf_attendance_rate > {{ consistent_threshold }} then 'At Risk'
            else 'Not Consistent'
        end as ewf_attendance_category
    from ewf_rates
)
select * from ewf_flags
