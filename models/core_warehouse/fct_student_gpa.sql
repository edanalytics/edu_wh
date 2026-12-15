-- SPDX-FileCopyrightText: 2022 Education Analytics
-- SPDX-License-Identifier: MPL-2.0

{{
  config(
    post_hook=[
        "alter table {{ this }} alter column k_student_academic_record set not null",
        "alter table {{ this }} alter column gpa_type set not null",
        "alter table {{ this }} add primary key (k_student_academic_record, gpa_type)",
        "alter table {{ this }} add constraint fk_{{ this.name }}_student foreign key (k_student) references {{ ref('dim_student') }}",
    ]
  )
}}

-- GPAs come from the newest API year that sent a non-null GPA, which can be older than the API year
-- fct_student_academic_record keeps. Each GPA keeps the k_student_academic_record from its own source row,
-- so there is no foreign key to fct_student_academic_record, and is_linked_to_academic_record says whether that
-- record is in fct_student_academic_record.
with gpas as (
    select * from {{ ref('int_ef3__student_academic_records__gpas') }}
),
academic_record as (
    select * from {{ ref('fct_student_academic_record') }}
),
dim_school as (
    select * from {{ ref('dim_school') }}
),
dim_student as (
    select * from {{ ref('dim_student') }}
),
formatted as (
    select
        gpas.k_student_academic_record,
        dim_student.k_student,  -- will be null if no dim_student record for this school year
        gpas.k_student_xyear,
        coalesce(gpas.k_lea, dim_school.k_lea) as k_lea,  -- fill district if record is specified at school level
        gpas.k_school,
        gpas.tenant_code,
        gpas.school_year,
        gpas.academic_term,
        gpas.gpa_type,
        gpas.gpa_value,
        gpas.is_cumulative,
        gpas.max_gpa_value,
        gpas.api_year as gpa_api_year,
        academic_record.k_student_academic_record is not null as is_linked_to_academic_record
    from gpas
    left join dim_school
        on gpas.k_school = dim_school.k_school
    left join dim_student
        on gpas.k_student_xyear = dim_student.k_student_xyear
        and gpas.school_year = dim_student.school_year
    left join academic_record
        on gpas.k_student_academic_record = academic_record.k_student_academic_record
)
select * from formatted
order by tenant_code, k_student
