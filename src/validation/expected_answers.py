"""Expected Gold answers, computed locally from the raw sources.

Source: BLS pr.data.1.AllData + pr.series, and the DataUSA population
API, computed 2026-12-14 with a plain local script (no Spark). The full
Q2 table for all 283 series lives in the working file used to compute
these spot checks; the values below are the checks the validation
script asserts against a live Gold layer.
"""

Q1 = {
    "mean_population": 322069808.0,
    "stddev_sample": 4158441.040908095,
    "stddev_pop": 3796119.936934378,
    "years_included": 6,
}

# series_id: (best_year, summed_value, quarters_in_year, is_complete_year)
Q2_SPOT_CHECKS = {
    "PRS30006032": (1994, 14.6, 4, True),
    "PRS30006011": (2022, 16.4, 4, True),
    "PRS30006063": (2025, 535.976, 4, True),
    # The partial-year case: best year has only 3 quarters.
    "PRS32006212": (1987, 18.7, 3, False),
}
Q2_SERIES_COUNT = 283

# year: (value, population or None)
Q3_SPOT_CHECKS = {
    1988: (2.1, None),
    2013: (0.5, 316128839),
    2018: (0.5, 327167439),
    2019: (-1.6, 328239523),
    2020: (-7.0, None),  # no population in the API for 2020
    2024: (-0.7, 340110990),
    2025: (-0.6, None),
    2026: (0.0, None),
}
Q3_ROW_COUNT = 39  # one Q01 row per year, 1988-2026
