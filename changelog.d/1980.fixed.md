Model versions retain inherited tests on same-name columns and inherit model tests for an empty `tests: []`, matching dbt's parser. An empty `data_tests: []` still disables model test inheritance.
