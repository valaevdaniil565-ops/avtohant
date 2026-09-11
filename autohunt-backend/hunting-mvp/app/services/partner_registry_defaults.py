from __future__ import annotations

import json


PARTNER_COMPANIES_REGISTRY_CURRENT_URL = (
    "https://disk.360.yandex.ru/edit/d/OXKY6z4VT59o27atNr99IiPegnqahzm72s0qoIz-cKg6MWJZOHVBTTNGdw"
)

LEGACY_PARTNER_COMPANIES_REGISTRY_URLS = {
    "https://docs.google.com/spreadsheets/d/1YUh5ZImOB8pW95WsK64wkZVqpecouvx8SnjnQwDtmhk/edit?gid=1517966699#gid=1517966699",
}

DEFAULT_PARTNER_BENCH_SOURCE_URLS = [
    "https://docs.google.com/spreadsheets/d/13lNYh9lTQpdXZmP9P7Ld5gZB2lhz4z2R/edit?usp=sharing&ouid=117254879133163587774&rtpof=true&sd=true",
    "https://docs.google.com/spreadsheets/d/18kxfas69gOHwNy_AYUZQ88b_LpDJLQD8-o5LAOny0V4/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1SlYscDZm6peAOikVF-6ITOQrIytu4GDLZUoJlz7bl_c/edit?usp=sharing",
    "https://docs.google.com/spreadsheets/d/1T1GL7_NCfFUi267xNIWERe4HtX3QV48yzjDOMY7HkMg/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/17WiFYCShDjXkGQWUDkNiDekTILMwR0S4NsSR48VvI3c/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/14IO-f8ajsLlJBUT3gGXJMK-RccFtesWUc2TfwZo-Ht4/edit#gid=0",
    "https://docs.google.com/spreadsheets/d/1uvcnlqVZzjYZpioECxasWgyp1QzslKEi/edit?gid=643742309#gid=643742309",
    "https://docs.google.com/spreadsheets/d/1i3E5mg4BGGYA8uarJcdOYaQfwbXsNFOmjc4dCz3DdRQ/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1a_niSOrZIbNTeDsbuzka0dGSqaG9z26Vf_fBiNWZgig/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1Eks3BDuTBYV9CMIqoUdnPLpXUb5o9cZQWGBUOiAUkbQ/edit?pli=1&gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1XV0RFk75AmLYsW8JJvrzlp2l93BwZ8aJyenq42D51DI/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/17XtxyUIXA78e7eycqw9cPyMJl5eSpgDfTACDWi6oolg/edit?usp=sharing",
    "https://docs.360.yandex.ru/docs/view?url=ya-disk-public%3A%2F%2FmxGDNLGyyRbKkD1Vgjp%2BmMxOIa0FJgQrOYVFqybhLBNZ6ji%2F%2FNQMNJbN48kNF1gbq%2FJ6bpmRyOJonT3VoXnDag%3D%3D&name=%D0%A1%D0%B2%D0%BE%D0%B1%D0%BE%D0%B4%D0%BD%D1%8B%D0%B5%20%D1%80%D0%B0%D0%B7%D1%80%D0%B0%D0%B1%D0%BE%D1%82%D1%87%D0%B8%D0%BA%D0%B8%20%D0%BA%D0%BE%D0%BC%D0%BF%D0%B0%D0%BD%D0%B8%D0%B8%20%22Brief%22.xlsx&nosw=1",
    "https://docs.google.com/spreadsheets/d/1DEg0Ad21KKS6MM5XO447K7Ki3x48-cZf6-36M6GJWJs/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1l8S56tKiF7uhdj09c1rTnufrJMDFoSVU8LrqoueITpE/edit?usp=sharing",
    "https://docs.google.com/spreadsheets/d/1RyWxZQH5tt33qIA5wV1nP7wlNDrJqeTlSjwpSs1KtZ4/edit?usp=sharing",
    "https://docs.google.com/spreadsheets/d/1a91bsEF-QphXdV_UkiIGVUsXad_-yIMpK0yx4UeW-So/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1HVOshyYl3oum5QCUSIFHy6vdgFFH5M3BTWE3Bdx_zEw/edit?clckid=46a73b96&clckid=7541336c&clckid=7fbb8870&clckid=8deb62e6&gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1qeXP_TG3AXRSvtgqVikzJvSHZkt-ZAzZSevYIKgqL44/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1i3E5mg4BGGYA8uarJcdOYaQfwbXsNFOmjc4dCz3DdRQ/edit?gid=1263570824#gid=1263570824",
    "https://docs.google.com/spreadsheets/d/180gir2WU_iV1MIxpTBoj2vextCbzd083KUNW0p3yhps/edit?usp=sharing",
    "https://docs.google.com/spreadsheets/d/1upP-l79HZWIt8HjRPQJLyMxYQFhZxtgth14IEuxrpQs/edit?gid=643233040#gid=643233040",
    "https://docs.google.com/spreadsheets/d/1VAfDRA2cBDDUXjihR5APn5v6uECi2NPp/edit?usp=sharing&ouid=104059904535447259568&rtpof=true&sd=true",
    "https://docs.google.com/spreadsheets/d/1heE-rDb608FAFB6FlwFxSHKSjIMkSD9f/edit?usp=sharing&ouid=113145630439877909166&rtpof=true&sd=true",
    "https://docs.google.com/spreadsheets/d/1iMGn6PwUzwROB3ZDydYdimA_t-Y6uZEC7zvZM9p1MqY/edit?gid=1943636397#gid=1943636397",
    "https://docs.google.com/spreadsheets/d/14O1PHtEg-gFM63rSqJFxXEk9O8pkdNFT3kc-1AIOCNw/edit?gid=0#gid=0",
    "https://docs.google.com/spreadsheets/d/1g1iPBcRoIrP4M0Jx-CIjaiYWXnFWFxVrIH9zvmcMLUw/edit?gid=0#gid=0",
]

DEFAULT_PARTNER_BENCH_SOURCE_URLS_JSON = json.dumps(DEFAULT_PARTNER_BENCH_SOURCE_URLS, ensure_ascii=False)

DEFAULT_TELEGRAM_VACANCY_CHANNELS_FROM_REGISTRY = [
    {"channel_ref": "https://t.me/+uM6S4YxGXX80MTky", "title": "ITQ vacancy channel"},
    {"channel_ref": "https://t.me/+mle20Et7idNhMjYy", "title": "Fortech vacancy channel"},
    {"channel_ref": "https://t.me/+I95h5DAq_AgyN2Ri", "title": "KVANDO vacancy channel"},
    {"channel_ref": "https://t.me/+W0099mGuEAs2NDUy", "title": "Holyweb outstaff"},
    {"channel_ref": "https://t.me/+ewGfYgssLmkwNTgy", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/IT_Test_Partners", "title": "IT Test || Partners", "username": "IT_Test_Partners"},
    {"channel_ref": "https://t.me/+QBx20f5Tnj8xMTQy", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/+ImsXL9MiW5gzN2Iy", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/dexagregator", "title": "DEX vacancy channel", "username": "dexagregator"},
    {"channel_ref": "https://t.me/+1wpsHk-KhkE4ZWFi", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/+1cdcXfWe4bkyOTYy", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/+cKKg44JhEpNlZmY6", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/+aaiRv_PmQ-c1NDVi", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/kesmaty_outstaff", "title": "kesmaty_outstaff", "username": "kesmaty_outstaff"},
    {"channel_ref": "https://t.me/jetlynFreedevelopers", "title": "jetlynFreedevelopers", "username": "jetlynFreedevelopers"},
    {"channel_ref": "https://t.me/+6NBaya-LefJmNGVi", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/stratosfera_outstaff", "title": "stratosfera_outstaff", "username": "stratosfera_outstaff"},
    {"channel_ref": "https://t.me/+5zlmk0M5asUxMzJi", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/advalange_it_outstaff", "title": "advalange_it_outstaff", "username": "advalange_it_outstaff"},
    {"channel_ref": "https://t.me/+9uC-QVYqwAc1Nzdi", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/+-oUQeq8gDHQwNGNi", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/+tLN8Wqxly4Q4NWFi", "title": "Partner vacancy channel"},
    {"channel_ref": "https://t.me/AGIMA_Outsource", "title": "AGIMA.Outsource", "username": "AGIMA_Outsource"},
    {"channel_ref": "https://t.me/+SuGtCjpACWxhMTVi", "title": "Partner vacancy channel"},
]
