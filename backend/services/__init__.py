# -*- coding: utf-8 -*-
"""稀疏映射台各工序服务与 HTTP 路由映射。"""
from __future__ import annotations

API_MAP = {
    'volumes': 'volumes_svc',
    'extents': 'extents_svc',
    'punches': 'punches_svc',
    'journals': 'journals_svc',
    'scrubs': 'scrubs_svc',
    'snaps': 'snaps_svc',
    'promotes': 'promotes_svc',
    'reports': 'reports_svc',
}
FIRST_PAGE = 'volumes'
GATE_MOD = 'map_gate'
