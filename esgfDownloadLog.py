#!/usr/bin/env python3
"""
esgf_download_test.py

Test CMIP6 file downloads across multiple ESGF data nodes, logging per-phase
connection timing, throughput, stability and integrity (SHA256).

Design notes
------------
* Standard library only (urllib/http.client/socket/ssl/hashlib). No pip
  installs.
* Cross-platform (Linux/WSL2, macOS, Windows).
* Direct HTTPS, anonymous only. If a target redirects to a login page, the
  attempt is logged as "auth_required" and skipped.
* Resilient: downloads resume via HTTP Range requests after any interruption,
  with exponential backoff, retrying until the file completes or the per-file
  attempt budget is exhausted. Resume count is logged.
* Integrity: streaming SHA256 computed during download and compared to the
  expected checksum (from ESGF metadata) when provided. File is deleted after
  verification (download -> verify -> discard -> next).
* Output: one JSON file (full detail) and one CSV (flat summary) per run.

PJD  2 Jul 2026 - flipped {stamp} in log files - get these to sequentially
                  order correctly in a directory listing.
PJD  2 Jul 2026 - reorganised timestamping.
PJD  3 Jul 2026 - cleanup ANL vs NERSC globus endpoints.
PJD  4 Jul 2026 - added NCI downloads.
PJD  4 Jul 2026 - added host diagnostics (rDNS, traceroute, ISP) and
                  optional geo/ISP lookups.
PJD  4 Jul 2026 - commented >2 GB targets to reduce test time, and
                  download burden.
PJD  4 Jul 2026 - added BSC, IPSL, LIU, NORESG targets.
PJD 10 Jul 2026 - added timeout in case of non-responsive nodes.
                  === NCI_1GB ===
                  diagnostics for esgf.nci.org.au (traceroute=on) ...
                  2026-07-09 17:32:41
PJD 10 Jul 2026 - take 2, deal with 403 error (NCI)
PJD 22 Jul 2026 - add platform tracking; macOS vs Win vs Linux downloads
                  macOS downloads have been alot faster.
PJD 22 Jul 2026 - add geolocation info from IP address.
PJD  2 Dec 2026 - a redirect to a non-https location (IPSL: vesg.ipsl.upmc.fr
                  -> http://esgf.ipsl.fr) or any unexpected error now fails
                  that target and the run continues, rather than ending the
                  run with a traceback.
PJD 15 Dec 2026 - catch https/http error more explicitly in logger

TODO: add additional nodes - dataset counts below targeting
experiment_id = historical
---
esgf3.dkrz.de (102801) - logged
esgf.ceda.ac.uk (45278) - logged
esgf.nci.org.au (43289) - logged
vesg.ipsl.upmc.fr (25691) - logged
noresg.nird.sigma2.no (18279) - logged
esg1.umr-cnrm.fr (18173) - downloads failing 260704
esgf.bsc.es (7583) - logged, only 1GB files
esgf-node2.cmcc.it (5052)
esg-dn1.nsc.liu.se (4832) - logged (esg-dn2.*(839),esg-dn3.*(631))
esgf.ichec.ie (1915)
esgdata.gfdl.noaa.gov (939)
esgf-cnr.hpc.ext.cineca.it (805)
dmiesgf0.dmi.dk (461)
esgf.rcec.sinica.edu.tw (350)
esgf-data.csc.fi (300)
cmip.fio.org.cn (279) - downloads failing 260704
esg.camscma.cn (228) - downloads failing 260704
esg-cccr.tropmet.res.in (99) - downloads failing 260704
s3.eu-dkrz-1.dkrz.cloud (17)

Edit the TARGETS list below with the files/nodes you want to test.
"""

import argparse
import csv
import errno
import getpass
import hashlib
import http.client
import json
import os
import platform
import re
import select
import shutil
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from urllib.parse import urlsplit

# --------------------------------------------------------------------------- #
# CONFIGURATION
# --------------------------------------------------------------------------- #

# Each target: a label (node + size hint) and the direct HTTPS URL.
# Optionally add "sha256" (from the ESGF metadata) to enable integrity checks.
# Fill these in with the actual replica URLs you resolve from the ESGF search
# API for your ~1 / ~2 / ~4 GB files on each node.
TARGETS = [
    # BSC - esgf
    {
        "label": "BSC_1GB",
        "url": "https://esgf.bsc.es/thredds/fileServer/esg_dataroot/a1u8-CMIP-r20/CMIP6/CMIP/EC-Earth-Consortium/EC-Earth3/historical/r20i1p1f1/day/hur/gr/v20210303/hur_day_EC-Earth3_historical_r20i1p1f1_gr_18500101-18501231.nc",
        "sha256": "616e02c9704f9b39f6585d3e1c1241abf18c21b94d7f8262ba2c37662cf8100d",
    },
    # CEDA - jasmin
    {
        "label": "CEDA_1GB",
        "url": "https://esgf.ceda.ac.uk/thredds/fileServer/esg_cmip6/CMIP6/CMIP/CCCma/CanESM5/historical/r1i1p2f1/Omon/thetao/gn/v20190429/thetao_Omon_CanESM5_historical_r1i1p2f1_gn_185001-186012.nc",
        "sha256": "fa7c3a0a6cbe4aec8805fda48948972a0bc42aec4fdd065ff3c5b61763522ea6",
    },
    # {
    #    "label": "CEDA_2GB",
    #    "url": "https://esgf.ceda.ac.uk/thredds/fileServer/esg_cmip6/CMIP6/CMIP/MOHC/UKESM1-0-LL/historical/r1i1p1f2/Omon/thetao/gn/v20190627/thetao_Omon_UKESM1-0-LL_historical_r1i1p1f2_gn_200001-201412.nc",
    #    "sha256": "8ad3a8d96cddf553fe9ab4b7494ca1049c9d5c070c79adc542af13f925644b41",
    # },
    # {
    #    "label": "CEDA_3GB",
    #    "url": "https://esgf.ceda.ac.uk/thredds/fileServer/esg_cmip6/CMIP6/CMIP/CNRM-CERFACS/CNRM-CM6-1/historical/r9i1p1f2/Omon/thetao/gn/v20190125/thetao_Omon_CNRM-CM6-1_historical_r9i1p1f2_gn_187501-189912.nc",
    #    "sha256": "e825584ab437e3e1c754d8e171378fb724486e5dfbbcbe53fc3b45fea645dec7",
    # },
    # {
    #    "label": "CEDA_9GB",
    #    "url": "https://esgf.ceda.ac.uk/thredds/fileServer/esg_cmip6/CMIP6/CMIP/MIROC/MIROC-ES2L/piControl/r1i1p1f2/Omon/thetao/gn/v20190823/thetao_Omon_MIROC-ES2L_piControl_r1i1p1f2_gn_225001-234912.nc",
    #    "sha256": "22836d086f0f441220d0608b2106497f98936a9e74539516a478ef26b07e93ab",
    # },
    # DKRZ - esgf3
    {
        "label": "DKRZ_1GB",
        "url": "https://esgf3.dkrz.de/thredds/fileServer/cmip6/CMIP/CCCma/CanESM5/historical/r1i1p2f1/Omon/thetao/gn/v20190429/thetao_Omon_CanESM5_historical_r1i1p2f1_gn_185001-186012.nc",
        "sha256": "fa7c3a0a6cbe4aec8805fda48948972a0bc42aec4fdd065ff3c5b61763522ea6",
    },
    # {
    #    "label": "DKRZ_2GB",
    #    "url": "https://esgf3.dkrz.de/thredds/fileServer/cmip6/CMIP/MOHC/UKESM1-0-LL/historical/r1i1p1f2/Omon/thetao/gn/v20190627/thetao_Omon_UKESM1-0-LL_historical_r1i1p1f2_gn_200001-201412.nc",
    #    "sha256": "8ad3a8d96cddf553fe9ab4b7494ca1049c9d5c070c79adc542af13f925644b41",
    # },
    # {
    #    "label": "DKRZ_3GB",
    #    "url": "https://esgf3.dkrz.de/thredds/fileServer/cmip6/CMIP/CNRM-CERFACS/CNRM-CM6-1/historical/r9i1p1f2/Omon/thetao/gn/v20190125/thetao_Omon_CNRM-CM6-1_historical_r9i1p1f2_gn_187501-189912.nc",
    #    "sha256": "e825584ab437e3e1c754d8e171378fb724486e5dfbbcbe53fc3b45fea645dec7",
    # },
    # {
    #    "label": "DKRZ_11GB",
    #    "url": "https://esgf3.dkrz.de/thredds/fileServer/cmip6/CMIP/MIROC/MIROC-ES2L/historical/r7i1p1f2/Omon/thetao/gr1/v20200731/thetao_Omon_MIROC-ES2L_historical_r7i1p1f2_gr1_185001-201412.nc",
    #    "sha256": "7b7b5be4d98fec9fc3db458ab9cceb54adcf26d4895f5151b18eb0461f39ca1a",
    # },
    # IPSL - vesg
    {
        "label": "IPSL_1GB",
        "url": "https://vesg.ipsl.upmc.fr/thredds/fileServer/cmip6/CMIP/IPSL/IPSL-CM5A2-INCA/historical/r1i1p1f1/E3hrPt/o3/gr/v20240619/o3_E3hrPt_IPSL-CM5A2-INCA_historical_r1i1p1f1_gr_185001010300-185101010000.nc",
        "sha256": "74b74462397db381104f051b3ffd9f9d9af86c54d0f28e2152b1e8dd73c25ce1",
    },
    # {
    #    "label": "IPSL_2GB",
    #    "url": "https://vesg.ipsl.upmc.fr/thredds/fileServer/cmip6/CMIP/IPSL/IPSL-CM5A2-INCA/historical/r1i1p1f1/Omon/thetao/gn/v20240619/thetao_Omon_IPSL-CM5A2-INCA_historical_r1i1p1f1_gn_187001-201412.nc",
    #    "sha256": "54bc662938571f5b94a6fad2179f6ae470a7dcdc660889e19495224bc508b3be",
    # },
    # {
    #    "label": "IPSL_3GB",
    #    "url": "https://vesg.ipsl.upmc.fr/thredds/fileServer/cmip6/CMIP/IPSL/IPSL-CM5A2-INCA/historical/r1i1p1f1/E3hr/uas/gr/v20240619/uas_E3hr_IPSL-CM5A2-INCA_historical_r1i1p1f1_gr_197901010130-201412312230.nc",
    #    "sha256": "68fd6dd22e5c7bf8e5150e208252c101e3642f74287a3c16e319de4b4f63c490",
    # }
    # {
    #    "label": "IPSL_10GB",
    #    "url": "https://vesg.ipsl.upmc.fr/thredds/fileServer/cmip6/CMIP/IPSL/IPSL-CM5A2-INCA/historical/r1i1p1f1/Eday/hus/gr/v20240619/hus_Eday_IPSL-CM5A2-INCA_historical_r1i1p1f1_gr_19500101-20141231.nc",
    #    "sha256": "fd1ec2bcf8ac918ac5380a4a9b2e5d9e9e58240b0e02c0b61c0cd9af7aa9cb70",
    # },
    # NCI - gadi
    {
        "label": "NCI_1GB",
        "url": "https://esgf.nci.org.au/thredds/fileServer/esgcet/replica/CMIP6/CMIP/CCCma/CanESM5/historical/r1i1p2f1/Omon/thetao/gn/v20190429/thetao_Omon_CanESM5_historical_r1i1p2f1_gn_185001-186012.nc",
        "sha256": "fa7c3a0a6cbe4aec8805fda48948972a0bc42aec4fdd065ff3c5b61763522ea6",
    },
    # {
    #    "label": "NCI_2GB",
    #    "url": "https://esgf.nci.org.au/thredds/fileServer/esgcet/replica/CMIP6/CMIP/MOHC/UKESM1-0-LL/historical/r16i1p1f2/Omon/thetao/gn/v20191209/thetao_Omon_UKESM1-0-LL_historical_r16i1p1f2_gn_200001-201412.nc",
    #    "sha256": "e1a8b1cb820ff81f963b7b4ed3f2bb08d3188128b5f44d7c124afaeb35e2c156",
    # },
    # {
    #    "label": "NCI_3GB",
    #    "url": "https://esgf.nci.org.au/thredds/fileServer/esgcet/replica/CMIP6/CMIP/CNRM-CERFACS/CNRM-CM6-1/historical/r9i1p1f2/Omon/thetao/gn/v20190125/thetao_Omon_CNRM-CM6-1_historical_r9i1p1f2_gn_187501-189912.nc",
    #    "sha256": "e825584ab437e3e1c754d8e171378fb724486e5dfbbcbe53fc3b45fea645dec7",
    # },
    # {
    #    "label": "NCI_11GB",
    #    "url": "https://esgf.nci.org.au/thredds/fileServer/esgcet/replica/CMIP6/CMIP/MIROC/MIROC-ES2L/historical/r1i1p1f2/Omon/thetao/gr1/v20200731/thetao_Omon_MIROC-ES2L_historical_r1i1p1f2_gr1_185001-201412.nc",
    #    "sha256": "36a71995bb3fa7a09903561917848fd8a404454af9755d1f8c9458f659d6312b",
    # },
    # NORESG - sigma2
    {
        "label": "NORESG_1GB",
        "url": "https://noresg.nird.sigma2.no/thredds/fileServer/esg_dataroot/cmor/CMIP6/CMIP/NCC/NorCPM1/historical/r4i1p1f1/Amon/hus/gn/v20200724/hus_Amon_NorCPM1_historical_r4i1p1f1_gn_185001-201412.nc",
        "sha256": "ce22a4694c5cd6901b6090fdcdf6bf3f946e9c2c6cd26b1b49cf347476274093",
    },
    # {
    #    "label": "NORESG_2GB",
    #    "url": "https://noresg.nird.sigma2.no/thredds/fileServer/esg_dataroot/cmor/CMIP6/CMIP/NCC/NorESM2-MM/historical/r1i1p1f1/Omon/wo/gr/v20191108/wo_Omon_NorESM2-MM_historical_r1i1p1f1_gr_185001-185912.nc",
    #    "sha256": "dfdf64c385f4ae8c760e9609197779393cf3e4bc652e73cfc4e267b97733156b",
    # },
    # {
    #    "label": "NORESG_12GB",
    #    "url": "https://noresg.nird.sigma2.no/thredds/fileServer/esg_dataroot/cmor/CMIP6/CMIP/NCC/NorCPM1/historical/r11i1p1f1/Omon/thetao/gr/v20200724/thetao_Omon_NorCPM1_historical_r11i1p1f1_gr_185001-201412.nc",
    #    "sha256": "6ea31d6e30a283746eb39a3eb6329126e0fdfb8cca818dc8b5dfcf486da0373f",
    # },
    # LIU - nsc
    {
        "label": "LIU_1GB",
        "url": "https://esg-dn1.nsc.liu.se/thredds/fileServer/esg_dataroot10/cmip6data/20250305_smhi_req00232/CMIP6/CMIP/EC-Earth-Consortium/EC-Earth3-HR/historical/r1i1p1f1/Omon/so/gn/v20250225/so_Omon_EC-Earth3-HR_historical_r1i1p1f1_gn_185101-185112.nc",
        "sha256": "8b0ca29dc71af8ccf11bf7c9670acbf8dae33f1239263a98419b5385350bddc8",
    },
    # {
    #    "label": "LIU_2GB",
    #    "url": "https://esg-dn1.nsc.liu.se/thredds/fileServer/esg_dataroot10/cmip6data/20250305_smhi_req00232/CMIP6/CMIP/EC-Earth-Consortium/EC-Earth3-HR/historical/r1i1p1f1/Omon/bigthetao/gn/v20250225/bigthetao_Omon_EC-Earth3-HR_historical_r1i1p1f1_gn_185101-185112.nc",
    #    "sha256": "5ba1b16e3b22f525ae9456b82aea0a27b96c11c3b1c8e8cfc69279f894d30dd0",
    # },
    # ORNL - artemis
    {
        "label": "ORNL_1GB",
        "url": "https://esgf-node.ornl.gov/thredds/fileServer/css03_data/CMIP6/CMIP/CCCma/CanESM5/historical/r1i1p2f1/Omon/thetao/gn/v20190429/thetao_Omon_CanESM5_historical_r1i1p2f1_gn_185001-186012.nc",
        "sha256": "fa7c3a0a6cbe4aec8805fda48948972a0bc42aec4fdd065ff3c5b61763522ea6",
    },
    # {
    #    "label": "ORNL_2GB",
    #    "url": "https://esgf-node.ornl.gov/thredds/fileServer/css03_data/CMIP6/CMIP/MOHC/UKESM1-0-LL/historical/r1i1p1f2/Omon/thetao/gn/v20190627/thetao_Omon_UKESM1-0-LL_historical_r1i1p1f2_gn_200001-201412.nc",
    #    "sha256": "8ad3a8d96cddf553fe9ab4b7494ca1049c9d5c070c79adc542af13f925644b41",
    # },
    # {
    #    "label": "ORNL_3GB",
    #    "url": "https://esgf-node.ornl.gov/thredds/fileServer/css03_data/CMIP6/CMIP/CNRM-CERFACS/CNRM-CM6-1/historical/r9i1p1f2/Omon/thetao/gn/v20190125/thetao_Omon_CNRM-CM6-1_historical_r9i1p1f2_gn_187501-189912.nc",
    #    "sha256": "e825584ab437e3e1c754d8e171378fb724486e5dfbbcbe53fc3b45fea645dec7",
    # },
    # Eagle - ANL
    {
        "label": "ANL-GLOBUS_1GB",
        "url": "https://g-52ba3.fd635.8443.data.globus.org/css03_data/CMIP6/CMIP/CCCma/CanESM5/historical/r1i1p2f1/Omon/thetao/gn/v20190429/thetao_Omon_CanESM5_historical_r1i1p2f1_gn_185001-186012.nc",
        "sha256": "fa7c3a0a6cbe4aec8805fda48948972a0bc42aec4fdd065ff3c5b61763522ea6",
    },
    # {
    #    "label": "ANL-GLOBUS_2GB",
    #    "url": "https://g-52ba3.fd635.8443.data.globus.org/css03_data/CMIP6/CMIP/MOHC/UKESM1-0-LL/historical/r1i1p1f2/Omon/thetao/gn/v20190627/thetao_Omon_UKESM1-0-LL_historical_r1i1p1f2_gn_200001-201412.nc",
    #    "sha256": "8ad3a8d96cddf553fe9ab4b7494ca1049c9d5c070c79adc542af13f925644b41",
    # },
    # {
    #    "label": "ANL-GLOBUS_3GB",
    #    "url": "https://g-52ba3.fd635.8443.data.globus.org/css03_data/CMIP6/CMIP/CNRM-CERFACS/CNRM-CM6-1/historical/r9i1p1f2/Omon/thetao/gn/v20190125/thetao_Omon_CNRM-CM6-1_historical_r9i1p1f2_gn_187501-189912.nc",
    #    "sha256": "e825584ab437e3e1c754d8e171378fb724486e5dfbbcbe53fc3b45fea645dec7",
    # },
    # {
    #    "label": "ANL-GLOBUS_11GB",
    #    "url": "https://g-52ba3.fd635.8443.data.globus.org/css03_data/CMIP6/CMIP/MIROC/MIROC-ES2L/historical/r7i1p1f2/Omon/thetao/gr1/v20200731/thetao_Omon_MIROC-ES2L_historical_r7i1p1f2_gr1_185001-201412.nc",
    #    "sha256": "7b7b5be4d98fec9fc3db458ab9cceb54adcf26d4895f5151b18eb0461f39ca1a",
    # },
    # Perlmutter - NERSC
    {
        "label": "NERSC-GLOBUS_1GB",
        "url": "https://g-eba899.6b7bd8.0ec8.data.globus.org/css03_data/CMIP6/CMIP/CCCma/CanESM5/historical/r1i1p2f1/Omon/thetao/gn/v20190429/thetao_Omon_CanESM5_historical_r1i1p2f1_gn_185001-186012.nc",
        "sha256": "fa7c3a0a6cbe4aec8805fda48948972a0bc42aec4fdd065ff3c5b61763522ea6",
    },
    # {
    #    "label": "NERSC-GLOBUS_2GB",
    #    "url": "https://g-eba899.6b7bd8.0ec8.data.globus.org/css03_data/CMIP6/CMIP/MOHC/UKESM1-0-LL/historical/r1i1p1f2/Omon/thetao/gn/v20190627/thetao_Omon_UKESM1-0-LL_historical_r1i1p1f2_gn_200001-201412.nc",
    #    "sha256": "8ad3a8d96cddf553fe9ab4b7494ca1049c9d5c070c79adc542af13f925644b41",
    # },
    # {
    #    "label": "NERSC-GLOBUS_3GB",
    #    "url": "https://g-eba899.6b7bd8.0ec8.data.globus.org/css03_data/CMIP6/CMIP/CNRM-CERFACS/CNRM-CM6-1/historical/r9i1p1f2/Omon/thetao/gn/v20190125/thetao_Omon_CNRM-CM6-1_historical_r9i1p1f2_gn_187501-189912.nc",
    #    "sha256": "e825584ab437e3e1c754d8e171378fb724486e5dfbbcbe53fc3b45fea645dec7",
    # },
    # {
    #    "label": "NERSC-GLOBUS_11GB",
    #    "url": "https://g-eba899.6b7bd8.0ec8.data.globus.org/css03_data/CMIP6/CMIP/MIROC/MIROC-ES2L/historical/r7i1p1f2/Omon/thetao/gr1/v20200731/thetao_Omon_MIROC-ES2L_historical_r7i1p1f2_gr1_185001-201412.nc",
    #    "sha256": "7b7b5be4d98fec9fc3db458ab9cceb54adcf26d4895f5151b18eb0461f39ca1a",
    # },
]

CHUNK_SIZE = 1 << 20  # 1 MiB read size
THROUGHPUT_SAMPLE_SEC = 5.0  # log a throughput sample every N seconds
BAR_REFRESH_SEC = 0.25  # redraw the on-screen progress bar this often
_BAR_ENABLED = True  # toggled off by --no-bar
MAX_ATTEMPTS = 100  # per-file (re)connection attempts before giving up
CONNECT_TIMEOUT = 30.0  # socket connect timeout (s)
READ_TIMEOUT = 60.0  # per-read socket timeout (s) -> detects mid-stream stalls
DNS_TIMEOUT = 15.0  # cap on hostname resolution (s) -> dead/slow DNS
BACKOFF_BASE = 2.0  # exponential backoff base (s)
BACKOFF_CAP = 60.0  # max backoff between attempts (s)
# Overall guards so an unresponsive node can't stall the whole run:
# abandon a file after this much wall time (30 min)
PER_FILE_DEADLINE_S = 1800.0
MAX_CONSECUTIVE_FAILS = 6  # give up on a file after this many *fruitless*
#                            attempts in a row (no bytes gained between them)
# Hard ceiling on any single attempt (connect+TLS+request+response+stream).
# A watchdog force-closes the socket if this is exceeded, so no individual
# blocking call can hang past it regardless of platform. Must exceed the sum
# of CONNECT_TIMEOUT + READ_TIMEOUT to avoid tripping on a healthy slow start.
PER_ATTEMPT_HARD_CAP_S = 180.0
# A connection that is alive but barely moving never trips the read timeout
# (every trickle of bytes resets it), so also drop an attempt whose average
# speed stays under LOW_SPEED_BPS for LOW_SPEED_WINDOW_S, and reconnect.
LOW_SPEED_BPS = 10_000  # bytes per second
LOW_SPEED_WINDOW_S = 60.0
# When an attempt gets nowhere, check whether the machine is online at all.
# If it is not, wait this long for the network to come back (a wifi drop or
# change of network usually recovers) and then stop the whole run rather than
# grinding through every remaining target.
OFFLINE_TIMEOUT_S = 300.0
OFFLINE_POLL_S = 5.0
# Well-known addresses used only to tell "this node is down" from "we are
# offline". IP literals, so the check needs no DNS.
CONNECTIVITY_ANCHORS = (("1.1.1.1", 443), ("8.8.8.8", 443), ("9.9.9.9", 443))
# Cap on any single diagnostic step (reverse DNS, ISP lookup, ...).
DIAG_STEP_TIMEOUT_S = 20.0
MAX_REDIRECTS = 5
USER_AGENT = "esgf-download-test/1.0 (+stdlib)"

# Network diagnostics
TRACEROUTE_MAX_HOPS = 30
TRACEROUTE_TIMEOUT_S = 60  # overall cap on the traceroute subprocess
TRACEROUTE_PER_HOP_MS = 2000  # per-hop probe wait
# IP-info service for optional ISP/ASN/geo lookup (opt-in via --isp).
# Returns JSON; no key required for light use.
ISP_LOOKUP_URL = "https://ipinfo.io/{ip}/json"
ISP_LOOKUP_TIMEOUT_S = 10
# Origin geolocation for log provenance (on by default; disable with --no-geo).
# Tried in order until one succeeds. All are HTTPS + no API key, because plain
# HTTP (e.g. ip-api.com free tier) is silently blocked on many corporate/
# campus/WSL2 networks and just times out. Each entry maps a provider's JSON
# into our common schema.
GEO_PROVIDERS = ("ipwho.is", "freeipapi", "ipapi.co")
GEO_LOOKUP_TIMEOUT_S = 6  # short: a blocked lookup shouldn't stall the run

# Heuristic: a redirect Location matching any of these implies a login wall.
AUTH_HINTS = (
    "openid",
    "oauth",
    "login",
    "keycloak",
    "idp",
    "auth",
    "esg-orp",
    "j_spring_openid_security_check",
)


# --------------------------------------------------------------------------- #
# HELPERS
# --------------------------------------------------------------------------- #


def now_iso():
    return datetime.now(timezone.utc).isoformat()


def human_rate(bytes_per_sec):
    mb = bytes_per_sec / (1 << 20)
    return round(mb, 3)


def human_bytes(n):
    if n is None:
        return "?"
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if n < 1024 or unit == "TB":
            return f"{n:.1f}{unit}" if unit != "B" else f"{int(n)}B"
        n /= 1024


def fmt_eta(seconds):
    if seconds is None or seconds < 0:
        return "--:--"
    seconds = int(seconds)
    h, rem = divmod(seconds, 3600)
    m, s = divmod(rem, 60)
    return f"{h:d}:{m:02d}:{s:02d}" if h else f"{m:02d}:{s:02d}"


def render_progress_bar(label, downloaded, total, rate_bps, width=28):
    """Render a single-line progress bar to stderr using carriage return.
    Falls back to a byte counter when total size is unknown."""
    if not sys.stderr.isatty() or not _BAR_ENABLED:
        return  # don't spew control chars into redirected logs/pipes
    speed = f"{human_rate(rate_bps):.2f}MB/s" if rate_bps else "  --  "
    if total:
        frac = min(1.0, downloaded / total)
        filled = int(width * frac)
        bar = "#" * filled + "-" * (width - filled)
        eta = fmt_eta((total - downloaded) / rate_bps) if rate_bps else "--:--"
        line = (
            f"  {label:<20.20} [{bar}] {frac*100:5.1f}%  "
            f"{human_bytes(downloaded)}/{human_bytes(total)}  "
            f"{speed}  ETA {eta}"
        )
    else:
        line = f"  {label:<20.20} {human_bytes(downloaded)} " f"(size unknown)  {speed}"
    # pad to clear any leftover chars from a longer previous line
    sys.stderr.write("\r" + line.ljust(96)[:96])
    sys.stderr.flush()


def finish_progress_bar():
    if sys.stderr.isatty() and _BAR_ENABLED:
        sys.stderr.write("\n")
        sys.stderr.flush()


def looks_like_auth(location):
    loc = (location or "").lower()
    return any(h in loc for h in AUTH_HINTS)


# --------------------------------------------------------------------------- #
# DIAGNOSTICS  (best-effort, degrade gracefully, minimal deps)
# --------------------------------------------------------------------------- #


def notify(msg):
    """One timestamped status line, so a pause is never a silent one."""
    print(f"  {datetime.now().strftime('%H:%M:%S')}  {msg}", flush=True)


def _run_bounded(fn, timeout, default=None):
    """Run fn() but wait at most `timeout` seconds for it. Returns its result,
    or `default` if it raises or overruns. Several stdlib calls (DNS lookups
    inside urlopen, gethostbyaddr, ...) take no timeout and can block for
    minutes on a dead network; this keeps them from stalling the run. An
    overrunning call is left behind in a daemon thread."""
    import threading

    box = {}

    def _work():
        try:
            box["value"] = fn()
        except Exception:  # noqa: BLE001 - best-effort by design
            pass

    th = threading.Thread(target=_work, daemon=True)
    th.start()
    th.join(timeout)
    return box.get("value", default)


def _tcp_reachable(addr, port, timeout):
    try:
        socket.create_connection((addr, port), timeout=timeout).close()
        return True
    except OSError:
        return False


def network_reachable(host=None, timeout=4.0):
    """True if this machine can open a TCP connection to anything useful: a
    well-known anchor, the target host, or any other node in TARGETS. The
    other nodes matter on networks whose firewall blocks the anchors: one
    dead node must not be mistaken for being offline. All probes run in
    parallel, so the answer takes at most about 2 x `timeout` seconds."""
    import threading

    hits = []

    def _anchor(addr, port):
        if _tcp_reachable(addr, port, timeout):
            hits.append(addr)

    def _node(name):
        try:
            info = _getaddrinfo_with_timeout(name, 443, timeout)
            if _tcp_reachable(info[0][4][0], 443, timeout):
                hits.append(name)
        except Exception:  # noqa: BLE001
            pass

    names = [host] if host else []
    for t in TARGETS:
        h = urlsplit(t.get("url", "")).hostname
        if h and h not in names:
            names.append(h)
    threads = [threading.Thread(target=_anchor, args=a, daemon=True)
               for a in CONNECTIVITY_ANCHORS]
    threads += [threading.Thread(target=_node, args=(n,), daemon=True)
                for n in names[:12]]
    for th in threads:
        th.start()
    deadline = time.perf_counter() + 2 * timeout + 1
    while time.perf_counter() < deadline:
        if hits:
            return True
        if not any(th.is_alive() for th in threads):
            break
        time.sleep(0.05)
    return bool(hits)


def wait_for_network(host, max_wait):
    """Poll until the network is reachable again or max_wait seconds pass.
    Returns True if it came back."""
    start = time.perf_counter()
    notify(f"network unreachable; waiting up to {max_wait:.0f}s for it to "
           "return")
    while time.perf_counter() - start < max_wait:
        time.sleep(min(OFFLINE_POLL_S,
                       max(0.1, max_wait - (time.perf_counter() - start))))
        if network_reachable(host):
            notify(f"network is back after "
                   f"{time.perf_counter() - start:.0f}s; resuming")
            return True
    return False


def get_public_ip():
    """Best-effort public IP via a tiny HTTPS GET. Returns str or None."""
    def _fetch():
        req = urllib.request.Request(
            "https://api.ipify.org", headers={"User-Agent": USER_AGENT}
        )
        with urllib.request.urlopen(req, timeout=ISP_LOOKUP_TIMEOUT_S) as r:
            return r.read().decode().strip()
    return _run_bounded(_fetch, DIAG_STEP_TIMEOUT_S)


def lookup_isp(ip):
    """
    Opt-in ISP/ASN/geo lookup for an IP (no offline equivalent exists).
    Returns a dict subset or {"error": ...}. Never raises.
    """
    if not ip:
        return {"error": "no ip"}

    def _fetch():
        try:
            url = ISP_LOOKUP_URL.format(ip=ip)
            req = urllib.request.Request(
                url, headers={"User-Agent": USER_AGENT})
            with urllib.request.urlopen(
                    req, timeout=ISP_LOOKUP_TIMEOUT_S) as r:
                data = json.loads(r.read().decode())
            # Keep a tidy, stable subset.
            return {
                k: data.get(k)
                for k in ("ip", "org", "asn", "city", "region", "country",
                          "loc")
                if k in data
            }
        except Exception as e:
            return {"error": f"{type(e).__name__}: {e}"}

    return _run_bounded(_fetch, DIAG_STEP_TIMEOUT_S,
                        {"error": f"timed out after {DIAG_STEP_TIMEOUT_S:.0f}s"})


def get_local_ip():
    """Determine the primary outbound local IP without sending data."""
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            s.connect(("8.8.8.8", 80))  # no packets sent for UDP connect
            return s.getsockname()[0]
        finally:
            s.close()
    except Exception:
        return None


def reverse_dns(ip):
    # gethostbyaddr takes no timeout and can block for a long time offline.
    return _run_bounded(lambda: socket.gethostbyaddr(ip)[0], 10.0)


def traceroute(host):
    """
    Best-effort traceroute using the OS-native binary.

    Returns dict with raw output, parsed hop count, tool used, and status.
    Never raises; logs 'unavailable' if no suitable binary or it fails.
    """
    out = {"tool": None, "hop_count": None, "status": None, "raw": None}
    system = platform.system()

    if system == "Windows":
        exe = shutil.which("tracert")
        if not exe:
            out["status"] = "unavailable: tracert not found"
            return out
        cmd = [
            exe,
            "-d",
            "-h",
            str(TRACEROUTE_MAX_HOPS),
            "-w",
            str(TRACEROUTE_PER_HOP_MS),
            host,
        ]
    else:
        exe = shutil.which("traceroute")
        if not exe:
            out["status"] = (
                "unavailable: traceroute not installed "
                "(try `apt install traceroute` / `brew install traceroute`)"
            )
            return out
        # -n numeric, -m max hops, -w per-hop wait (s), -q 1 probe
        cmd = [
            exe,
            "-n",
            "-m",
            str(TRACEROUTE_MAX_HOPS),
            "-w",
            str(max(1, TRACEROUTE_PER_HOP_MS // 1000)),
            "-q",
            "1",
            host,
        ]

    out["tool"] = os.path.basename(exe)
    try:
        proc = subprocess.run(
            cmd, capture_output=True, text=True, timeout=TRACEROUTE_TIMEOUT_S
        )
        raw = (proc.stdout or "") + (proc.stderr or "")
        out["raw"] = raw.strip()
        out["hop_count"] = _parse_hop_count(raw, system)
        out["status"] = "ok" if out["hop_count"] is not None else "ran_unparsed"
    except subprocess.TimeoutExpired:
        out["status"] = f"unavailable: timed out after {TRACEROUTE_TIMEOUT_S}s"
    except Exception as e:
        out["status"] = f"unavailable: {type(e).__name__}: {e}"
    return out


def _parse_hop_count(raw, system):
    """Count numbered hop lines in traceroute/tracert output."""
    hops = 0
    for line in raw.splitlines():
        s = line.strip()
        m = re.match(r"^(\d+)\b", s)
        if m:
            hops = max(hops, int(m.group(1)))
    return hops or None


def _http_get_json_ipv4(url, timeout, _redirects=3):
    """GET a URL over IPv4 and return the parsed JSON. Raises on failure.

    IPv4 is forced because on WSL2/dual-stack hosts a stalled IPv6 route is a
    common cause of silent timeouts on these tiny lookup calls. Every step is
    bounded: the DNS lookup, the connect, the TLS handshake and each read."""
    parts = urlsplit(url)
    host, port = parts.hostname, parts.port or 443
    infos = _getaddrinfo_with_timeout(host, port, min(timeout, DNS_TIMEOUT),
                                      family=socket.AF_INET)
    raw = socket.create_connection(infos[0][4][:2], timeout=timeout)
    try:
        ssock = ssl.create_default_context().wrap_socket(
            raw, server_hostname=host)
    except Exception:
        raw.close()
        raise
    conn = http.client.HTTPSConnection(host, port, timeout=timeout)
    conn.sock = ssock
    try:
        path = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
        conn.request("GET", path, headers={
            "Host": host, "User-Agent": USER_AGENT,
            "Accept": "application/json"})
        resp = conn.getresponse()
        body = resp.read()
        if resp.status in (301, 302, 303, 307, 308) and _redirects > 0:
            loc = resp.getheader("Location", "")
            if loc.startswith("/"):
                loc = f"https://{parts.netloc}{loc}"
            if loc.startswith("https://"):
                return _http_get_json_ipv4(loc, timeout, _redirects - 1)
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status} {resp.reason}")
        return json.loads(body.decode())
    finally:
        conn.close()


def _geo_from_ipwho(ip=None):
    url = f"https://ipwho.is/{ip}" if ip else "https://ipwho.is/"
    d = _http_get_json_ipv4(url, GEO_LOOKUP_TIMEOUT_S)
    if not d.get("success", True):
        raise RuntimeError(d.get("message", "ipwho.is reported failure"))
    conn = d.get("connection", {}) or {}
    return {
        "public_ip": d.get("ip"),
        "country": d.get("country"),
        "country_code": d.get("country_code"),
        "region": d.get("region"),
        "city": d.get("city"),
        "latitude": d.get("latitude"),
        "longitude": d.get("longitude"),
        "isp": conn.get("isp") or conn.get("org"),
        "org": conn.get("org"),
        "asn": (f"AS{conn.get('asn')}" if conn.get("asn") else None),
        "_provider": "ipwho.is",
    }


def _geo_from_freeipapi(ip=None):
    url = (f"https://freeipapi.com/api/json/{ip}" if ip
           else "https://freeipapi.com/api/json")
    d = _http_get_json_ipv4(url, GEO_LOOKUP_TIMEOUT_S)
    return {
        "public_ip": d.get("ipAddress"),
        "country": d.get("countryName"),
        "country_code": d.get("countryCode"),
        "region": d.get("regionName"),
        "city": d.get("cityName"),
        "latitude": d.get("latitude"),
        "longitude": d.get("longitude"),
        "isp": d.get("isp"),
        "org": d.get("isp"),
        "asn": d.get("asn"),
        "_provider": "freeipapi.com",
    }


def _geo_from_ipapi_co(ip=None):
    url = f"https://ipapi.co/{ip}/json/" if ip else "https://ipapi.co/json/"
    d = _http_get_json_ipv4(url, GEO_LOOKUP_TIMEOUT_S)
    if d.get("error"):
        raise RuntimeError(d.get("reason", "ipapi.co reported error"))
    return {
        "public_ip": d.get("ip"),
        "country": d.get("country_name"),
        "country_code": d.get("country_code"),
        "region": d.get("region"),
        "city": d.get("city"),
        "latitude": d.get("latitude"),
        "longitude": d.get("longitude"),
        "isp": d.get("org"),
        "org": d.get("org"),
        "asn": d.get("asn"),
        "_provider": "ipapi.co",
    }


_GEO_DISPATCH = {
    "ipwho.is": _geo_from_ipwho,
    "freeipapi": _geo_from_freeipapi,
    "ipapi.co": _geo_from_ipapi_co,
}


def _geolocate(ip=None):
    """Shared multi-provider geolocation. ip=None geolocates the caller's own
    public IP (origin); a given ip geolocates that address (destination node).
    Tries each HTTPS no-key provider until one returns usable data."""
    attempts = []
    for name in GEO_PROVIDERS:
        fn = _GEO_DISPATCH.get(name)
        if not fn:
            continue
        try:
            result = fn(ip)
            if result.get("public_ip") or result.get("country"):
                return result
            attempts.append(f"{name}: empty response")
        except Exception as e:
            attempts.append(f"{name}: {type(e).__name__}: {e}")
    return {"error": "all geo providers failed", "attempts": attempts}


def geolocate_origin():
    """
    Best-effort geolocation of this machine's public IP, for log provenance.
    Tries several HTTPS, no-key providers in order until one works. Returns a
    tidy dict (with "_provider" noting which succeeded) or, if all fail,
    {"error": ...} listing what was tried. Never raises. This is what tells you
    a log came from Dakar vs Colombo.
    """
    return _geolocate(None)


def geolocate_ip(ip):
    """Geolocate a specific IP (the ESGF node's peer IP), so each log records
    where the data came *from* as well as where it went *to*. Never raises."""
    if not ip:
        return {"error": "no ip"}
    return _geolocate(ip)


def get_all_local_ips():
    """All local IPs bound to this host (best-effort), for multi-homed boxes."""
    ips = set()
    try:
        for info in _run_bounded(
                lambda: socket.getaddrinfo(socket.gethostname(), None),
                5.0, []):
            ip = info[4][0]
            if not ip.startswith("127.") and ip != "::1":
                ips.add(ip)
    except Exception:
        pass
    primary = get_local_ip()
    if primary:
        ips.add(primary)
    return sorted(ips)


def collect_origin_identity(do_geo):
    """
    Self-identifying provenance for the log: who/where/what machine produced it.
    Captured once per run, on by default so colleagues' logs are always
    attributable without needing to pass any flags.
    """
    fqdn = None
    try:
        # getfqdn does a reverse lookup, which can block offline.
        fqdn = _run_bounded(socket.getfqdn, 5.0)
    except Exception:
        pass
    identity = {
        "hostname": socket.gethostname(),
        "fqdn": fqdn,
        "username": _safe_username(),
        "local_ips": get_all_local_ips(),
        "timezone": _local_timezone(),
        "geo": geolocate_origin() if do_geo else {"status": "skipped (--no-geo)"},
    }
    return identity


def _safe_username():
    try:
        return getpass.getuser()
    except Exception:
        return os.environ.get("USER") or os.environ.get("USERNAME")


def _local_timezone():
    try:
        offset = time.strftime("%z")
        name = time.strftime("%Z")
        return f"{name} (UTC{offset[:3]}:{offset[3:]})" if offset else name
    except Exception:
        return None


def _windows_edition():
    """Return e.g. 'Windows 11' vs 'Windows 10' by inspecting the build number.
    Both report platform.release()=='10'; build >= 22000 means Windows 11."""
    try:
        ver = platform.version()  # e.g. '10.0.22631'
        build = int(ver.split(".")[2])
        name = "Windows 11" if build >= 22000 else "Windows 10"
        return f"{name} (build {build})"
    except Exception:
        rel = platform.release()
        return f"Windows {rel}"


def _os_description():
    """Human-friendly OS label that distinguishes Win10/11, macOS version, and
    Linux distro where possible. Falls back gracefully."""
    system = platform.system()
    try:
        if system == "Windows":
            return _windows_edition()
        if system == "Darwin":
            mac = platform.mac_ver()[0]  # e.g. '14.5'
            return f"macOS {mac}" if mac else "macOS"
        if system == "Linux":
            # Prefer /etc/os-release PRETTY_NAME (stdlib freedesktop reader on
            # Python 3.10+, manual parse otherwise). Detect WSL too.
            distro = None
            try:
                info = platform.freedesktop_os_release()
                distro = info.get("PRETTY_NAME") or info.get("NAME")
            except Exception:
                try:
                    with open("/etc/os-release") as fh:
                        for line in fh:
                            if line.startswith("PRETTY_NAME="):
                                distro = line.split(
                                    "=", 1)[1].strip().strip('"')
                                break
                except Exception:
                    pass
            rel = platform.release()  # kernel; WSL shows e.g. '...-microsoft-...'
            is_wsl = "microsoft" in rel.lower() or "wsl" in rel.lower()
            label = distro or "Linux"
            if is_wsl:
                label += " (WSL)"
            return f"{label}, kernel {rel}"
        return platform.platform()
    except Exception:
        return platform.platform()


def _lib_versions():
    """Versions of libraries relevant to download/TLS behaviour. All stdlib
    here, but capturing versions makes cross-machine comparison meaningful."""
    import zlib
    vers = {}
    try:
        vers["openssl"] = ssl.OPENSSL_VERSION
    except Exception:
        vers["openssl"] = None
    try:
        vers["zlib"] = zlib.ZLIB_VERSION
    except Exception:
        vers["zlib"] = None
    try:
        vers["ssl_module"] = ".".join(
            str(x) for x in ssl.OPENSSL_VERSION_INFO[:3])
    except Exception:
        vers["ssl_module"] = None
    return vers


def _platform_details():
    """Full platform + runtime fingerprint for the log, so results from
    Windows/macOS/Linux (and different Python/OpenSSL builds) are comparable."""
    return {
        "os_description": _os_description(),   # e.g. 'Windows 11 (build 22631)'
        "system": platform.system(),           # Windows / Darwin / Linux
        "release": platform.release(),
        "version": platform.version(),
        "machine": platform.machine(),         # e.g. AMD64 / arm64 / x86_64
        "processor": platform.processor(),
        "architecture": platform.architecture()[0],  # e.g. '64bit'
        "platform_raw": platform.platform(),   # full raw string
        "python_version": platform.python_version(),
        "python_implementation": platform.python_implementation(),  # CPython
        "python_compiler": platform.python_compiler(),
        "python_build": " ".join(platform.python_build()),
        "libraries": _lib_versions(),
    }


def collect_run_diagnostics(do_isp, do_geo=True):
    """Host/platform/network context captured once per run."""
    local_ip = get_local_ip()
    # If geo is on we get the public IP from the geo lookup for free; only fall
    # back to the dedicated public-IP probe when geo is off but --isp is on.
    public_ip = get_public_ip() if (do_isp and not do_geo) else None
    diag = {
        "origin": collect_origin_identity(do_geo),
        "hostname": socket.gethostname(),
        "platform_details": _platform_details(),
        "platform": platform.platform(),
        "system": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "python_version": platform.python_version(),
        "python_build": " ".join(platform.python_build()),
        "local_ip": local_ip,
        "public_ip": public_ip,
        "isp_lookup_enabled": do_isp,
        "local_isp": lookup_isp(public_ip) if do_isp else None,
    }
    return diag


def collect_host_diagnostics(host, do_isp, do_trace, do_geo=True):
    """Per-target-host network context (resolution, rDNS, traceroute, ISP,
    and geolocation of the node so each log records where data came *from*)."""
    ips = []
    try:
        infos = _getaddrinfo_with_timeout(host, 443, DNS_TIMEOUT)
        ips = sorted({i[4][0] for i in infos})
    except Exception:
        pass
    primary = ips[0] if ips else None
    if not primary:
        # The name does not resolve: the node's DNS is broken or, far more
        # often, we are offline. Every remaining step would only wait on the
        # network, so skip them and let the download attempt decide.
        why = "skipped: host did not resolve (offline?)"
        return {
            "host": host, "resolved_ips": [], "reverse_dns": None,
            "dest_isp": None, "dest_geo": {"status": why},
            "traceroute": {"status": why},
        }
    return {
        "host": host,
        "resolved_ips": ips,
        "reverse_dns": reverse_dns(primary),
        "dest_isp": lookup_isp(primary) if do_isp else None,
        "dest_geo": (geolocate_ip(primary) if do_geo
                     else {"status": "skipped (--no-geo)"}),
        "traceroute": (
            traceroute(host) if do_trace else {
                "status": "skipped (--no-traceroute)"}
        ),
    }


def _getaddrinfo_with_timeout(host, port, timeout, family=0):
    """socket.getaddrinfo has no timeout arg and can hang on a dead resolver.
    Run it in a daemon thread and bound the wait, so DNS can't stall the run.
    Cross-platform, stdlib only. Raises socket.gaierror/timeout on failure."""
    import threading

    result = {}

    def _resolve():
        try:
            result["ok"] = socket.getaddrinfo(
                host, port, family=family, proto=socket.IPPROTO_TCP)
        except Exception as e:  # noqa: BLE001 - re-raised in caller thread
            result["err"] = e

    th = threading.Thread(target=_resolve, daemon=True)
    th.start()
    th.join(timeout)
    if th.is_alive():
        # The thread is stuck in the C resolver; we abandon it (daemon, so it
        # won't block interpreter exit) and treat this as a timeout.
        raise TimeoutError(
            f"DNS resolution for {host!r} exceeded {timeout}s")
    if "err" in result:
        raise result["err"]
    return result["ok"]


class _SocketWatchdog:
    """Force-closes a socket after a hard timeout, unblocking any stuck call.

    Phase timeouts (connect/TLS/read) each bound a single operation, but a
    pathological node can chain many just-under-timeout stalls and keep one
    attempt alive far too long. This watchdog is the backstop: a timer thread
    shuts the socket down after `cap` seconds, which makes whatever syscall is
    currently blocked (connect, handshake, getresponse, recv) raise an OSError
    that the normal error path then handles. Cross-platform (no signals), so it
    works identically on Windows, macOS and Linux.

    Usage:
        wd = _SocketWatchdog(cap)
        wd.arm(sock)        # call once the socket exists
        ... do work ...
        wd.disarm()         # on success, before returning
    """

    def __init__(self, cap):
        import threading
        self._cap = cap
        self._timer = None
        self._sock = None
        self._threading = threading
        self.fired = False

    def _fire(self):
        self.fired = True
        s = self._sock
        if s is not None:
            try:
                s.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            try:
                s.close()
            except Exception:
                pass

    def arm(self, sock):
        self._sock = sock
        if self._timer is None:
            self._timer = self._threading.Timer(self._cap, self._fire)
            self._timer.daemon = True
            self._timer.start()

    def disarm(self):
        if self._timer is not None:
            self._timer.cancel()
            self._timer = None


def open_connection(url, timeout, watchdog=None):
    """
    Open an HTTPS connection with per-phase timing.

    Returns (conn, host, path, timings) where timings has dns/tcp/tls seconds.
    Raises on failure.
    """
    parts = urlsplit(url)
    if parts.scheme != "https":
        raise ValueError(
            f"Only https is supported, got scheme={parts.scheme!r}")
    host = parts.hostname
    port = parts.port or 443
    path = parts.path + (("?" + parts.query) if parts.query else "")

    timings = {}

    t0 = time.perf_counter()
    addrinfo = _getaddrinfo_with_timeout(host, port, DNS_TIMEOUT)
    timings["dns_s"] = round(time.perf_counter() - t0, 4)

    family, socktype, proto, _, sockaddr = addrinfo[0]
    sock = socket.socket(family, socktype, proto)
    if watchdog is not None:
        watchdog.arm(sock)

    # Non-blocking connect bounded by select(): this guarantees the connect
    # phase can never block longer than `timeout`, even on platforms/paths
    # where a blocking connect with settimeout() misbehaves (e.g. a firewall
    # silently dropping SYN/ACK). This is the fix for "still waiting for an
    # active connection" hangs.
    t1 = time.perf_counter()
    sock.setblocking(False)
    err = sock.connect_ex(sockaddr)
    if err not in (0, errno.EINPROGRESS, errno.EWOULDBLOCK,
                   getattr(errno, "EAGAIN", errno.EWOULDBLOCK)):
        sock.close()
        raise OSError(err, f"connect_ex failed: {os.strerror(err)}")
    if err != 0:
        _, wready, xready = select.select([], [sock], [sock], timeout)
        if not wready and not xready:
            sock.close()
            raise TimeoutError(
                f"TCP connect to {sockaddr[0]}:{sockaddr[1]} exceeded "
                f"{timeout}s")
        soerr = sock.getsockopt(socket.SOL_SOCKET, socket.SO_ERROR)
        if soerr != 0:
            sock.close()
            raise OSError(soerr, f"connect failed: {os.strerror(soerr)}")
    sock.setblocking(True)
    sock.settimeout(timeout)
    timings["tcp_connect_s"] = round(time.perf_counter() - t1, 4)

    ctx = ssl.create_default_context()
    t2 = time.perf_counter()
    ssock = ctx.wrap_socket(sock, server_hostname=host)
    timings["tls_handshake_s"] = round(time.perf_counter() - t2, 4)
    timings["tls_version"] = ssock.version()
    timings["peer_ip"] = sockaddr[0]
    # Enforce a read timeout for the whole life of this socket, so a node that
    # accepts the connection then goes silent mid-stream can't hang us.
    ssock.settimeout(READ_TIMEOUT)
    # Keep the watchdog pointed at the live (wrapped) socket.
    if watchdog is not None:
        watchdog.arm(ssock)
        watchdog._sock = ssock

    conn = http.client.HTTPSConnection(host, port, timeout=timeout)
    conn.sock = ssock  # reuse the socket we already connected + timed
    return conn, host, path, timings


def request_with_redirects(url, headers, timeout, max_redirects=MAX_REDIRECTS,
                           watchdog=None):
    """
    Issue a GET, following redirects manually so we can detect auth walls.

    Returns (conn, response, final_url, timings, redirect_chain).
    response is an open HTTPResponse positioned at the body, OR
    raises AuthRequired / http.client errors.
    """
    redirect_chain = []
    current = url
    for _ in range(max_redirects + 1):
        conn, host, path, timings = open_connection(current, timeout, watchdog)
        req_headers = dict(headers)
        req_headers.setdefault("Host", host)
        req_headers.setdefault("User-Agent", USER_AGENT)
        req_headers.setdefault("Accept", "*/*")

        t_send = time.perf_counter()
        conn.request("GET", path, headers=req_headers)
        resp = conn.getresponse()
        timings["ttfb_s"] = round(time.perf_counter() - t_send, 4)

        if resp.status in (301, 302, 303, 307, 308):
            location = resp.getheader("Location", "")
            redirect_chain.append(
                {"from": current, "status": resp.status, "location": location}
            )
            resp.read()
            conn.close()
            if looks_like_auth(location):
                raise AuthRequired(location)
            # resolve relative redirects
            if location.startswith("/"):
                p = urlsplit(current)
                location = f"{p.scheme}://{p.netloc}{location}"
            # Only https is followed. A node that sends us to plain http (or
            # nowhere) has moved or is misconfigured; retrying gives the same
            # answer, so report it instead of looping.
            if urlsplit(location).scheme != "https":
                raise UnsupportedRedirect(
                    f"HTTP {resp.status} from {urlsplit(current).hostname} "
                    f"redirects to a non-https location: {location!r}",
                    redirect_chain)
            current = location
            continue

        return conn, resp, current, timings, redirect_chain

    raise RuntimeError("Too many redirects")


class AuthRequired(Exception):
    pass


class HTTPStatusError(RuntimeError):
    """The node answered, but with an HTTP error status instead of the file."""

    def __init__(self, status, reason, body=b""):
        self.status, self.reason = status, reason
        super().__init__(f"HTTP {status} {reason}: {body[:200]!r}")


# Statuses that mean "this request will not work", as opposed to "try again
# later" (408, 429, 5xx). Retrying them with a long backoff only wastes time,
# so a target is dropped once the node has given such an answer this often.
HTTP_REFUSAL_STATUSES = {400, 401, 403, 404, 405, 410, 451}
MAX_HTTP_REFUSALS = 2


class UnsupportedRedirect(Exception):
    """A redirect we will not follow (non-https or empty Location)."""

    def __init__(self, message, redirect_chain=None):
        super().__init__(message)
        self.redirect_chain = redirect_chain or []


# --------------------------------------------------------------------------- #
# CORE DOWNLOAD
# --------------------------------------------------------------------------- #


def download_target(target, tmp_dir, progress_path=None):
    """
    Download one target with resume + backoff. Returns a result dict.

    If progress_path is given, appends a JSON line there on every throughput
    sample and on each state change (connect, resume, error, done), so an
    interrupted in-flight download still leaves a durable trail on disk.
    """
    label = target["label"]
    url = target["url"]
    expected_sha = (target.get("sha256") or "").lower().strip()

    def log_progress(event, **extra):
        if not progress_path:
            return
        rec = {"ts": now_iso(), "label": label, "event": event}
        rec.update(extra)
        try:
            with open(progress_path, "a") as pf:
                pf.write(json.dumps(rec) + "\n")
                pf.flush()
                os.fsync(pf.fileno())
        except OSError:
            pass

    result = {
        "label": label,
        "url": url,
        "started": now_iso(),
        "status": "pending",
        "expected_sha256": expected_sha or None,
        "computed_sha256": None,
        "sha256_match": None,
        "total_bytes": None,
        "downloaded_bytes": 0,
        # How we know the whole file arrived: "size" (matches the size the
        # server reported), "sha256" (checksum matches), "eof_probe" (server
        # confirmed there is nothing after the last byte) or "clean_end"
        # (stream ended without any error; no size or checksum to check).
        "completion_evidence": None,
        "network_offline": False,  # True if this file was abandoned offline
        "accept_ranges": None,
        "resumes": 0,
        "attempts": 0,
        "wall_time_s": 0.0,
        "active_transfer_s": 0.0,
        "avg_rate_MBps": None,
        "first_connect_timings": None,
        "throughput_samples": [],  # (elapsed_s, instantaneous_MBps)
        "stalls": 0,  # read timeouts / resets encountered
        "errors": [],
        "redirect_chain": [],
        "finished": None,
    }

    tmp_path = os.path.join(tmp_dir, f"{label}.part")
    sha = hashlib.sha256()
    downloaded = 0
    # If a partial exists from a prior attempt in this run, hash it back in.
    if os.path.exists(tmp_path):
        with open(tmp_path, "rb") as f:
            for blk in iter(lambda: f.read(CHUNK_SIZE), b""):
                sha.update(blk)
                downloaded += len(blk)
    result["downloaded_bytes"] = downloaded

    wall_start = time.perf_counter()
    consecutive_fails = 0  # attempts in a row that gained zero bytes
    bytes_at_attempt_start = downloaded
    eof_probes = 0  # extra requests made only to confirm the end of the file
    http_refusals = 0  # answers such as 403/404 that retrying will not fix
    host = urlsplit(url).hostname

    while result["attempts"] < MAX_ATTEMPTS:
        # --- overall guards: never let a dead node stall the run ---
        elapsed = time.perf_counter() - wall_start
        if elapsed > PER_FILE_DEADLINE_S:
            result["errors"].append(
                f"aborted: per-file deadline of {PER_FILE_DEADLINE_S:.0f}s "
                f"exceeded ({elapsed:.0f}s elapsed, {downloaded} bytes)")
            log_progress("deadline_exceeded", downloaded_bytes=downloaded,
                         elapsed_s=round(elapsed, 1))
            break
        if consecutive_fails >= MAX_CONSECUTIVE_FAILS:
            result["errors"].append(
                f"aborted: {consecutive_fails} consecutive failed attempts "
                f"with no progress (node likely unresponsive)")
            log_progress("node_unresponsive", downloaded_bytes=downloaded,
                         consecutive_fails=consecutive_fails)
            break

        result["attempts"] += 1
        bytes_at_attempt_start = downloaded
        headers = {}
        if downloaded > 0:
            headers["Range"] = f"bytes={downloaded}-"

        watchdog = _SocketWatchdog(PER_ATTEMPT_HARD_CAP_S)
        try:
            conn, resp, final_url, timings, chain = request_with_redirects(
                url, headers, CONNECT_TIMEOUT, watchdog=watchdog
            )
            if chain:
                result["redirect_chain"] = chain
            if result["first_connect_timings"] is None:
                result["first_connect_timings"] = timings

            # Validate response status
            if downloaded > 0 and resp.status == 200:
                # Server ignored Range -> restart from scratch
                result["accept_ranges"] = False
                sha = hashlib.sha256()
                downloaded = 0
            elif downloaded > 0 and resp.status == 206:
                result["accept_ranges"] = True
            elif resp.status == 200:
                result["accept_ranges"] = (
                    resp.getheader("Accept-Ranges", "").lower() == "bytes"
                )
            elif resp.status == 416:
                # Range not satisfiable: nothing exists past the bytes we
                # hold, so the file is complete.
                resp.read()
                conn.close()
                if downloaded > 0:
                    result["completion_evidence"] = "eof_probe"
                break
            else:
                body = resp.read(512)
                conn.close()
                raise HTTPStatusError(resp.status, resp.reason, body)

            # Determine total size
            clen = resp.getheader("Content-Length")
            crange = resp.getheader("Content-Range")  # bytes start-end/total
            if crange and "/" in crange:
                try:
                    result["total_bytes"] = int(crange.rsplit("/", 1)[1])
                except ValueError:
                    pass
            elif clen and result["total_bytes"] is None:
                result["total_bytes"] = downloaded + int(clen)

            # Stream the body
            transfer_start = time.perf_counter()
            sample_anchor = transfer_start
            sample_bytes = 0
            bar_anchor = transfer_start
            bar_bytes = 0
            bar_rate = 0.0
            log_progress(
                "transfer_start",
                downloaded_bytes=downloaded,
                total_bytes=result["total_bytes"],
                attempt=result["attempts"],
            )
            render_progress_bar(label, downloaded, result["total_bytes"], 0.0)
            # Past connect/TLS/response: the read-timeout + no-progress window
            # now guard the body, so stand the hard-cap watchdog down.
            watchdog.disarm()
            # read1() hands back whatever has arrived instead of waiting for
            # a full CHUNK_SIZE. On a slow link read() can sit for minutes
            # filling one chunk, with the progress bar frozen and none of the
            # checks below getting a turn.
            read_some = getattr(resp, "read1", None) or resp.read
            slow_anchor = transfer_start
            slow_bytes = 0
            deadline_cut = False
            f = open(tmp_path, "ab" if downloaded else "wb")
            try:
                while True:
                    try:
                        chunk = read_some(CHUNK_SIZE)
                    except (socket.timeout, TimeoutError):
                        result["stalls"] += 1
                        raise
                    if not chunk:
                        break
                    f.write(chunk)
                    sha.update(chunk)
                    n = len(chunk)
                    downloaded += n
                    sample_bytes += n
                    bar_bytes += n
                    slow_bytes += n

                    nowt = time.perf_counter()

                    # The per-file deadline applies mid-transfer too, not only
                    # between attempts.
                    if nowt - wall_start > PER_FILE_DEADLINE_S:
                        deadline_cut = True
                        break
                    # Alive but crawling: give up on this connection.
                    if nowt - slow_anchor >= LOW_SPEED_WINDOW_S:
                        if slow_bytes / (nowt - slow_anchor) < LOW_SPEED_BPS:
                            result["stalls"] += 1
                            raise TimeoutError(
                                f"stalled: under {LOW_SPEED_BPS / 1000:.0f} "
                                f"kB/s for {LOW_SPEED_WINDOW_S:.0f}s")
                        slow_anchor = nowt
                        slow_bytes = 0

                    # Refresh the on-screen bar ~4x/sec with a recent-rate estimate.
                    if nowt - bar_anchor >= BAR_REFRESH_SEC:
                        bar_rate = bar_bytes / (nowt - bar_anchor)
                        render_progress_bar(
                            label, downloaded, result["total_bytes"], bar_rate
                        )
                        bar_anchor = nowt
                        bar_bytes = 0

                    if nowt - sample_anchor >= THROUGHPUT_SAMPLE_SEC:
                        rate = sample_bytes / (nowt - sample_anchor)
                        result["throughput_samples"].append(
                            [round(nowt - wall_start, 2), human_rate(rate)]
                        )
                        result["downloaded_bytes"] = downloaded
                        pct = (
                            round(100.0 * downloaded /
                                  result["total_bytes"], 1)
                            if result["total_bytes"]
                            else None
                        )
                        log_progress(
                            "sample",
                            elapsed_s=round(nowt - wall_start, 2),
                            downloaded_bytes=downloaded,
                            total_bytes=result["total_bytes"],
                            percent=pct,
                            instant_MBps=human_rate(rate),
                            resumes=result["resumes"],
                            stalls=result["stalls"],
                        )
                        sample_anchor = nowt
                        sample_bytes = 0
            finally:
                f.close()
                # Final bar paint for this segment, then move to a new line.
                render_progress_bar(label, downloaded,
                                    result["total_bytes"], bar_rate)
                finish_progress_bar()
                result["active_transfer_s"] += time.perf_counter() - \
                    transfer_start
                conn.close()

            result["downloaded_bytes"] = downloaded

            # Any forward progress this attempt clears the failure streak.
            if downloaded > bytes_at_attempt_start:
                consecutive_fails = 0

            if deadline_cut:
                continue  # the guard at the top of the loop records the abort

            # Completed?
            if result["total_bytes"] is not None:
                if downloaded >= result["total_bytes"]:
                    result["completion_evidence"] = "size"
                    break
            else:
                # The server never told us the file size (e.g. a chunked
                # response), so a stream that simply ends proves nothing:
                # after a dropped connection the resumed stream can also end
                # early. Accept the end only on real evidence.
                if expected_sha and sha.hexdigest() == expected_sha:
                    result["completion_evidence"] = "sha256"
                    break
                if not expected_sha and not result["errors"]:
                    result["completion_evidence"] = "clean_end"
                    break
                if downloaded == bytes_at_attempt_start:
                    # Asked for the bytes after ours and got none.
                    result["completion_evidence"] = "eof_probe"
                    break
                if not result["accept_ranges"] or eof_probes >= 3:
                    # Cannot ask for "the rest" (no Range support) or already
                    # tried. With no errors along the way the clean end
                    # stands; otherwise it stays unproven.
                    if not result["errors"]:
                        result["completion_evidence"] = "clean_end"
                    break
                # Otherwise ask for whatever follows our last byte: more data
                # means the stream was cut short and we carry on; HTTP 416 or
                # an empty reply confirms we have the whole file.
                eof_probes += 1
                log_progress(
                    "eof_probe",
                    downloaded_bytes=downloaded,
                    probe=eof_probes,
                )
                continue
            # Short read without error -> loop will resume via Range
            result["resumes"] += 1
            log_progress(
                "resume",
                downloaded_bytes=downloaded,
                total_bytes=result["total_bytes"],
                resumes=result["resumes"],
            )

        except AuthRequired as e:
            result["status"] = "auth_required"
            result["errors"].append(f"auth redirect -> {e}")
            result["finished"] = now_iso()
            result["wall_time_s"] = round(time.perf_counter() - wall_start, 2)
            log_progress("auth_required", downloaded_bytes=downloaded)
            _cleanup(tmp_path)
            return result

        except UnsupportedRedirect as e:
            # Permanent for this URL: record it and move to the next target.
            result["redirect_chain"] = e.redirect_chain
            result["errors"].append(
                f"attempt {result['attempts']}: unsupported redirect: {e}")
            log_progress("unsupported_redirect", attempt=result["attempts"],
                         error=str(e), downloaded_bytes=downloaded)
            notify(f"{label}: {e}; skipping this target")
            break

        except (
            socket.timeout,
            TimeoutError,
            ConnectionError,
            http.client.HTTPException,
            ssl.SSLError,
            OSError,
            RuntimeError,
        ) as e:
            result["resumes"] += 1 if downloaded > 0 else 0
            if watchdog.fired:
                msg = (f"attempt {result['attempts']}: hard cap "
                       f"{PER_ATTEMPT_HARD_CAP_S:.0f}s exceeded, socket "
                       f"force-closed ({type(e).__name__})")
            else:
                msg = f"attempt {result['attempts']}: {type(e).__name__}: {e}"
            result["errors"].append(msg)
            backoff = min(BACKOFF_CAP, BACKOFF_BASE **
                          min(result["attempts"], 6))
            log_progress(
                "error",
                attempt=result["attempts"],
                error=msg,
                downloaded_bytes=downloaded,
                backoff_s=round(backoff, 1),
                watchdog_fired=watchdog.fired,
            )
            remaining = PER_FILE_DEADLINE_S - \
                (time.perf_counter() - wall_start)
            # Count this as a fruitless attempt only if it gained no bytes;
            # a partial-then-dropped connection resets the streak instead.
            if downloaded > bytes_at_attempt_start:
                consecutive_fails = 0
            elif not network_reachable(host):
                # Nothing gained and nothing reachable: this is our network,
                # not the node. Wait for it rather than burning attempts, and
                # if it stays down, stop.
                log_progress("network_offline", attempt=result["attempts"],
                             downloaded_bytes=downloaded)
                if wait_for_network(host, min(OFFLINE_TIMEOUT_S,
                                              max(0.0, remaining))):
                    log_progress("network_restored",
                                 downloaded_bytes=downloaded)
                    continue  # retry straight away, streak untouched
                if remaining > OFFLINE_TIMEOUT_S:
                    result["network_offline"] = True
                    result["errors"].append(
                        f"aborted: network offline for "
                        f"{OFFLINE_TIMEOUT_S:.0f}s")
                    log_progress("network_offline_abort",
                                 downloaded_bytes=downloaded)
                    break
                continue  # deadline reached while offline; loop top aborts
            else:
                consecutive_fails += 1
            # Say what actually went wrong, not only the exception type.
            if isinstance(e, HTTPStatusError):
                why = f"HTTP {e.status} {e.reason}".strip()
            else:
                why = f"{type(e).__name__}: {e}"[:90]
            if (isinstance(e, HTTPStatusError)
                    and e.status in HTTP_REFUSAL_STATUSES):
                http_refusals += 1
                if http_refusals >= MAX_HTTP_REFUSALS:
                    result["errors"].append(
                        f"aborted: node answered {why} "
                        f"{http_refusals} times; not retrying")
                    log_progress("http_refused", status=e.status,
                                 downloaded_bytes=downloaded)
                    notify(f"{why}: the node will not serve this file; "
                           "skipping this target")
                    break
            notify(f"{why}; retrying in "
                   f"{min(backoff, max(0.0, remaining)):.0f}s "
                   f"(attempt {result['attempts']}, "
                   f"{human_bytes(downloaded)} so far)")
            # Don't sleep past the per-file deadline.
            if remaining <= 0:
                continue  # loop-top guard will abort cleanly
            time.sleep(min(backoff, remaining))
            continue

        except Exception as e:  # noqa: BLE001
            # Anything not anticipated above (a malformed URL or header, a
            # bug). One target must never take the rest of the run with it:
            # record what happened and move on.
            msg = (f"attempt {result['attempts']}: unexpected "
                   f"{type(e).__name__}: {e}")
            result["errors"].append(msg)
            log_progress("unexpected_error", attempt=result["attempts"],
                         error=msg, downloaded_bytes=downloaded)
            notify(f"{label}: unexpected {type(e).__name__}: {e}; "
                   "skipping this target")
            break
        finally:
            watchdog.disarm()

    # --- finalize ---
    result["wall_time_s"] = round(time.perf_counter() - wall_start, 2)
    result["downloaded_bytes"] = downloaded
    if result["active_transfer_s"] > 0:
        result["avg_rate_MBps"] = human_rate(
            downloaded / result["active_transfer_s"])

    # Complete only on evidence gathered above. Earlier errors no longer rule
    # a download out: a transfer that was interrupted, resumed and then proven
    # whole (by size, checksum or end-of-file probe) did succeed.
    complete = downloaded > 0 and result["completion_evidence"] is not None

    if complete:
        result["computed_sha256"] = sha.hexdigest()
        if expected_sha:
            result["sha256_match"] = result["computed_sha256"] == expected_sha
            result["status"] = (
                "verified" if result["sha256_match"] else "checksum_mismatch"
            )
        else:
            result["status"] = "complete_unverified"
    elif result["status"] == "pending":
        result["status"] = "failed"

    _cleanup(tmp_path)  # discard the file regardless of outcome
    result["finished"] = now_iso()
    log_progress(
        "done",
        status=result["status"],
        downloaded_bytes=downloaded,
        total_bytes=result["total_bytes"],
        sha256_match=result["sha256_match"],
        wall_time_s=result["wall_time_s"],
        avg_rate_MBps=result["avg_rate_MBps"],
    )
    return result


def _cleanup(path):
    try:
        if os.path.exists(path):
            os.remove(path)
    except OSError:
        pass


# --------------------------------------------------------------------------- #
# OUTPUT
# --------------------------------------------------------------------------- #

CSV_FIELDS = [
    "origin_hostname",
    "origin_country",
    "origin_city",
    "origin_isp",
    "origin_public_ip",
    "origin_geo_status",
    "origin_lat",
    "origin_lon",
    "os_description",
    "python_version",
    "openssl_version",
    "label",
    "status",
    "url",
    "host",
    "total_bytes",
    "downloaded_bytes",
    "accept_ranges",
    "attempts",
    "resumes",
    "stalls",
    "wall_time_s",
    "active_transfer_s",
    "avg_rate_MBps",
    "sha256_match",
    "dns_s",
    "tcp_connect_s",
    "tls_handshake_s",
    "ttfb_s",
    "peer_ip",
    "tls_version",
    "reverse_dns",
    "hop_count",
    "traceroute_status",
    "dest_org",
    "dest_country",
    "dest_city",
    "dest_lat",
    "dest_lon",
    "started",
    "finished",
]


def flatten_for_csv(r, host_diag=None, origin=None, platform_details=None):
    t = r.get("first_connect_timings") or {}
    hd = host_diag or {}
    tr = hd.get("traceroute") or {}
    isp = hd.get("dest_isp") or {}
    dgeo = hd.get("dest_geo") or {}
    o = origin or {}
    pd = platform_details or {}
    pl = pd.get("libraries") or {}
    geo = o.get("geo") or {}
    if geo.get("error"):
        geo_status = geo["error"]
    elif geo.get("status"):  # e.g. "skipped (--no-geo)"
        geo_status = geo["status"]
    elif geo.get("public_ip") or geo.get("country"):
        geo_status = "ok" + \
            (f" ({geo['_provider']})" if geo.get("_provider") else "")
    else:
        geo_status = None
    return {
        "origin_hostname": o.get("hostname"),
        "origin_country": geo.get("country"),
        "origin_city": geo.get("city"),
        "origin_isp": geo.get("isp"),
        "origin_public_ip": geo.get("public_ip"),
        "origin_geo_status": geo_status,
        "origin_lat": geo.get("latitude"),
        "origin_lon": geo.get("longitude"),
        "os_description": pd.get("os_description"),
        "python_version": pd.get("python_version"),
        "openssl_version": pl.get("openssl"),
        "label": r["label"],
        "status": r["status"],
        "url": r["url"],
        "host": r.get("host"),
        "total_bytes": r["total_bytes"],
        "downloaded_bytes": r["downloaded_bytes"],
        "accept_ranges": r["accept_ranges"],
        "attempts": r["attempts"],
        "resumes": r["resumes"],
        "stalls": r["stalls"],
        "wall_time_s": r["wall_time_s"],
        "active_transfer_s": r["active_transfer_s"],
        "avg_rate_MBps": r["avg_rate_MBps"],
        "sha256_match": r["sha256_match"],
        "dns_s": t.get("dns_s"),
        "tcp_connect_s": t.get("tcp_connect_s"),
        "tls_handshake_s": t.get("tls_handshake_s"),
        "ttfb_s": t.get("ttfb_s"),
        "peer_ip": t.get("peer_ip"),
        "tls_version": t.get("tls_version"),
        "reverse_dns": hd.get("reverse_dns"),
        "hop_count": tr.get("hop_count"),
        "traceroute_status": tr.get("status"),
        # Prefer geo (on by default) for country; fall back to ISP lookup.
        "dest_org": dgeo.get("org") or isp.get("org"),
        "dest_country": dgeo.get("country") or isp.get("country"),
        "dest_city": dgeo.get("city"),
        "dest_lat": dgeo.get("latitude"),
        "dest_lon": dgeo.get("longitude"),
        "started": r["started"],
        "finished": r["finished"],
    }


def _atomic_write(path, write_fn):
    """Write via a temp file in the same dir, then os.replace -> never leaves a
    half-written output if the process dies mid-write."""
    d = os.path.dirname(path) or "."
    fd, tmp = tempfile.mkstemp(dir=d, prefix=".tmp_", suffix=".part")
    try:
        with os.fdopen(fd, "w", newline="") as f:
            write_fn(f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except Exception:
        try:
            os.remove(tmp)
        except OSError:
            pass
        raise


def flush_outputs(run_meta, json_path, csv_path):
    """Persist the full run state to JSON and CSV. Safe to call repeatedly;
    each call fully rewrites both files atomically so a crash can't corrupt
    already-completed results."""

    def _json(f):
        json.dump(run_meta, f, indent=2)

    _atomic_write(json_path, _json)

    def _csv(f):
        rd = run_meta.get("run_diagnostics") or {}
        origin = rd.get("origin")
        pdetails = rd.get("platform_details")
        w = csv.DictWriter(f, fieldnames=CSV_FIELDS)
        w.writeheader()
        for r in run_meta["results"]:
            hd = run_meta["host_diagnostics"].get(r.get("host"))
            w.writerow(flatten_for_csv(r, hd, origin, pdetails))

    _atomic_write(csv_path, _csv)


def parse_args(argv):
    p = argparse.ArgumentParser(
        description="Test CMIP6 downloads across ESGF nodes with timing, "
        "stability and network diagnostics."
    )
    p.add_argument(
        "--isp",
        action="store_true",
        help="Enable ISP/ASN/geo lookups (one HTTPS GET per IP to "
        "ipinfo.io). Off by default to stay self-contained.",
    )
    p.add_argument(
        "--no-traceroute",
        action="store_true",
        help="Skip traceroute (otherwise run best-effort using the "
        "OS-native tracert/traceroute binary).",
    )
    p.add_argument(
        "--no-bar",
        action="store_true",
        help="Disable the live progress bar (auto-disabled anyway when "
        "stderr is not a terminal, e.g. when piping to a log file).",
    )
    p.add_argument(
        "--no-geo",
        action="store_true",
        help="Disable origin geolocation. By default the log records the "
        "machine's country/city/ISP + public IP (one lightweight HTTPS call) "
        "so shared logs are self-identifying; use this for privacy.",
    )
    p.add_argument(
        "--deadline",
        type=float,
        default=None,
        metavar="SECONDS",
        help="Max wall-clock time to spend per file before giving up and "
        f"moving on (default {PER_FILE_DEADLINE_S:.0f}s). Guards against an "
        "unresponsive node stalling the whole run.",
    )
    p.add_argument(
        "--offline-timeout",
        type=float,
        default=None,
        metavar="SECONDS",
        help="If the network drops, wait this long for it to return before "
        f"stopping the run (default {OFFLINE_TIMEOUT_S:.0f}s).",
    )
    return p.parse_args(argv)


def main(argv=None):
    args = parse_args(argv if argv is not None else sys.argv[1:])
    do_isp = args.isp
    do_trace = not args.no_traceroute
    do_geo = not args.no_geo
    global _BAR_ENABLED, PER_FILE_DEADLINE_S, OFFLINE_TIMEOUT_S
    _BAR_ENABLED = not args.no_bar
    if args.deadline is not None:
        PER_FILE_DEADLINE_S = args.deadline
    if args.offline_timeout is not None:
        OFFLINE_TIMEOUT_S = args.offline_timeout

    if not TARGETS:
        print(
            "No TARGETS configured. Edit the TARGETS list at the top of the "
            "script with your resolved ESGF file URLs, then re-run.",
            file=sys.stderr,
        )
        return 2

    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    out_dir = os.path.dirname(os.path.abspath(__file__))
    json_path = os.path.join(out_dir, f"{stamp}_esgf_results.json")
    csv_path = os.path.join(out_dir, f"{stamp}_esgf_results.csv")

    run_meta = {
        "run_started": now_iso(),
        "platform": platform.platform(),
        "python": platform.python_version(),
        "config": {
            "chunk_size": CHUNK_SIZE,
            "max_attempts": MAX_ATTEMPTS,
            "connect_timeout": CONNECT_TIMEOUT,
            "read_timeout": READ_TIMEOUT,
            "low_speed_bps": LOW_SPEED_BPS,
            "low_speed_window_s": LOW_SPEED_WINDOW_S,
            "offline_timeout_s": OFFLINE_TIMEOUT_S,
            "dns_timeout": DNS_TIMEOUT,
            "per_file_deadline_s": PER_FILE_DEADLINE_S,
            "max_consecutive_fails": MAX_CONSECUTIVE_FAILS,
            "per_attempt_hard_cap_s": PER_ATTEMPT_HARD_CAP_S,
            "isp_lookup": do_isp,
            "traceroute": do_trace,
            "geolocate_origin": do_geo,
        },
        "run_diagnostics": None,
        "host_diagnostics": {},
        "results": [],
    }

    print("Collecting run/host diagnostics ...", flush=True)
    run_meta["run_diagnostics"] = collect_run_diagnostics(do_isp, do_geo)

    # Print a provenance banner so it's obvious which machine/location this
    # log belongs to (also written into the JSON/CSV).
    origin = run_meta["run_diagnostics"].get("origin", {})
    pd = run_meta["run_diagnostics"].get("platform_details", {})
    geo = origin.get("geo", {})
    pl = pd.get("libraries", {}) if pd else {}
    print(
        f"  system: {pd.get('os_description')} | {pd.get('machine')} | "
        f"Python {pd.get('python_version')} "
        f"({pd.get('python_implementation')}) | {pl.get('openssl')}",
        flush=True,
    )
    if geo and "error" not in geo and "status" not in geo:
        print(
            f"  origin: {origin.get('hostname')} | "
            f"{geo.get('city')}, {geo.get('country')} | "
            f"{geo.get('isp')} | {geo.get('public_ip')} "
            f"[{geo.get('_provider', 'geo')}]",
            flush=True,
        )
    elif not do_geo:
        print(f"  origin: {origin.get('hostname')} (geo disabled via --no-geo)",
              flush=True)
    else:
        detail = geo.get("error", "unavailable")
        print(f"  origin: {origin.get('hostname')} "
              f"(geo unavailable: {detail})", flush=True)
        if geo.get("attempts"):
            for a in geo["attempts"]:
                print(f"    - {a}", flush=True)

    # Per-host diagnostics, cached so each node is probed once even if it
    # serves several files.
    host_diag_cache = {}

    with tempfile.TemporaryDirectory(prefix="esgf_dl_") as tmp_dir:
        for target in TARGETS:
            print(f"\n=== {target['label']} ===", flush=True)
            host = urlsplit(target["url"]).hostname
            if host and host not in host_diag_cache:
                print(
                    f"  diagnostics for {host} "
                    f"(traceroute={'on' if do_trace else 'off'}) ...",
                    flush=True,
                )
                host_diag_cache[host] = collect_host_diagnostics(
                    host, do_isp, do_trace, do_geo)
                run_meta["host_diagnostics"] = host_diag_cache

            print(f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
            progress_path = os.path.join(
                out_dir, f"{stamp}_esgf_progress.jsonl")
            r = download_target(target, tmp_dir, progress_path=progress_path)
            r["host"] = host
            run_meta["results"].append(r)
            print(
                f"  {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
                f"  status={r['status']}  bytes={r['downloaded_bytes']}"
                f"  resumes={r['resumes']}  stalls={r['stalls']}"
                f"  avg={r['avg_rate_MBps']} MB/s  sha_match={r['sha256_match']}",
                flush=True,
            )

            # Persist the complete run state after every file, so a later
            # failure never loses results already gathered.
            run_meta["run_finished"] = now_iso()
            flush_outputs(run_meta, json_path, csv_path)
            print(
                f"  logged -> {os.path.basename(json_path)} / "
                f"{os.path.basename(csv_path)}",
                flush=True,
            )

            if r.get("network_offline"):
                left = len(TARGETS) - len(run_meta["results"])
                run_meta["run_aborted"] = (
                    f"network offline for {OFFLINE_TIMEOUT_S:.0f}s during "
                    f"{target['label']}; {left} target(s) not attempted")
                flush_outputs(run_meta, json_path, csv_path)
                print(f"\nStopping: {run_meta['run_aborted']}.\n"
                      "Results so far are saved; re-run when the network is "
                      "back.", flush=True)
                break

    print(f"\nWrote:\n  {json_path}\n  {csv_path}")
    return 3 if run_meta.get("run_aborted") else 0


if __name__ == "__main__":
    sys.exit(main())
