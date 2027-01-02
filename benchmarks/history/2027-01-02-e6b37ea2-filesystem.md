<!--
Copyright 2026 The PyAthena authors

Licensed under the MIT License.
See LICENSE or https://opensource.org/licenses/MIT.

SPDX-License-Identifier: MIT
-->

# S3 filesystem re-measurement on 2027-01-02

This entry records the [filesystem suite](../README.md#filesystem-suite) and the [objects suite](../README.md#objects-suite) at commit [`e6b37ea2`](https://github.com/pyathena-dev/PyAthena/tree/e6b37ea238b4c47cdc39563bda76678adf1ddd7c/benchmarks).
It checks that the changes to `S3FileSystem` and `AioS3FileSystem` since the [entry of 2026-11-15](2026-11-15-1d9e5039-filesystem.md) did not slow them down.
s3fs did not run again; that entry has the comparison with it.

## Environment

| Item | Value |
| --- | --- |
| Commit | `e6b37ea238b4c47cdc39563bda76678adf1ddd7c`, with a clean checkout |
| Lockfile SHA-256 | `1673a04067cc941a490ec11a12e502321e03e7caf24d4a38e5a17eb0524b939f` |
| Default environment | Python 3.12.14 with boto3 and botocore 1.44.17, urllib3 2.8.0, and fsspec 2026.9.0 |
| `fs315` and `fs315t` environments | Python 3.15.2 and its free-threaded build, with the same versions |
| GIL | every trial of `fs315t` recorded the GIL as disabled, and every other trial as enabled |
| Host | one `c8gn.2xlarge` (arm64, 8 vCPUs, 16 GiB), Spot, Amazon Linux 2023, kernel 6.18.65, in `us-west-2d` |
| Single objects | zero bytes: 64 MiB (small), 256 MiB (medium), and 1 GiB (large), with 8 MiB blocks |
| Many objects | the medium set: 1,000 objects of 1 MiB, and a listing of 100,000 keys |

## Selection and run record

The queue had 102 jobs with five repetitions and no warmups, the PyAthena cases of the queue `step5-main-1` of the earlier entry: 8 and 40 workers with connection pools of 10 and 40, and concurrency 8 and 40 for many objects.
In the default environment, `get` was the only operation on single objects; `fs315` and `fs315t` also ran `read`, `write`, and `put`.

The first job started at 04:44 UTC and the last finished at 06:09 UTC.
Every job finished in its first attempt with exit code 0, and all 1,560 trials of the 312 cases succeeded.
The [cursor run](2027-01-02-e6b37ea2.md) of the same commit ran at the same time on other hosts.

## Findings

1. **Neither filesystem was slower than on 2026-11-15.**
   The median ratio of the throughput to that of the same case was 1.04 over all 312 cases.
   Of single objects, the median by operation and size was 1.00 to 1.06; the 1 GiB cases ran within 0.91 to 1.12 times.
2. **Batch uploads and copies ran faster, at a median of 1.15 to 1.19 times for `put`, `pipe`, and `copy`.**
   `cat`, `get`, `info`, `rm`, and `find` had medians of 1.02 to 1.07.
   The runs used different hosts, days, and versions of boto3, so the difference is not attributed to PyAthena's changes.
3. **Nine cases ran below 0.9 times the earlier throughput before rounding, without a common operation, API, or Python version.**
   Most of them are transfers of one object of 64 or 256 MiB, which take about a second or less.
4. **Free-threaded Python kept its advantage at concurrency 40.**
   `cat`, `get`, and `info` ran at 2.15 to 2.68 times their throughput on Python 3.15 with the GIL.

## Limits

- One host and five trials per case in one run; the variation between runs is not estimated.
- The objects hold zero bytes, and only the medium set of many objects ran.
- The checksum settings and the concurrency of 1 of the earlier entry did not run again.

## Results

Throughput from the median total time, and its ratio to that of the same case on 2026-11-15 ("vs 11-15").

### Many objects

The medium set, in objects per second:

| Operation | Concurrency | API | Python 3.12 | vs 11-15 | Python 3.15 | vs 11-15 | Python 3.15t | vs 11-15 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| cat | 8 | sync | 204.7 | 0.83 | 240.5 | 1.03 | 250.3 | 1.04 |
| cat | 8 | aio | 245.7 | 1.01 | 244.3 | 1.02 | 252.1 | 1.05 |
| cat | 40 | sync | 480.4 | 1.01 | 452.8 | 1.03 | 981.2 | 1.05 |
| cat | 40 | aio | 459.7 | 1.04 | 433.3 | 1.02 | 952.2 | 1.17 |
| get | 8 | sync | 179.2 | 1.04 | 180.4 | 1.10 | 182.9 | 1.10 |
| get | 8 | aio | 173.9 | 1.04 | 179.0 | 1.06 | 185.4 | 1.09 |
| get | 40 | sync | 280.4 | 1.05 | 274.3 | 1.04 | 703.6 | 1.04 |
| get | 40 | aio | 261.8 | 1.04 | 258.5 | 1.06 | 693.0 | 1.05 |
| put | 8 | sync | 182.7 | 1.16 | 183.7 | 1.24 | 180.7 | 1.23 |
| put | 8 | aio | 177.3 | 1.15 | 183.8 | 1.25 | 181.5 | 1.27 |
| put | 40 | sync | 464.0 | 1.07 | 453.4 | 1.10 | 716.2 | 1.24 |
| put | 40 | aio | 430.8 | 1.05 | 424.0 | 1.09 | 695.5 | 1.21 |
| pipe | 8 | sync | 178.3 | 1.17 | 187.3 | 1.24 | 178.6 | 1.26 |
| pipe | 8 | aio | 182.2 | 1.21 | 189.8 | 1.26 | 181.4 | 1.27 |
| pipe | 40 | sync | 541.8 | 1.07 | 526.0 | 1.09 | 741.7 | 1.18 |
| pipe | 40 | aio | 520.4 | 1.06 | 493.6 | 1.07 | 756.7 | 1.25 |
| copy | 8 | sync | 115.5 | 1.19 | 119.0 | 1.20 | 113.8 | 1.16 |
| copy | 8 | aio | 119.1 | 1.29 | 118.0 | 1.18 | 112.8 | 1.17 |
| copy | 40 | sync | 421.7 | 1.10 | 405.3 | 1.07 | 501.8 | 1.14 |
| copy | 40 | aio | 403.5 | 1.13 | 385.1 | 1.11 | 494.4 | 1.15 |
| rm | 8 | sync | 1,265.0 | 1.08 | 1,298.8 | 1.17 | 1,130.6 | 0.94 |
| rm | 8 | aio | 1,231.7 | 1.02 | 1,321.2 | 1.10 | 1,239.0 | 1.09 |
| rm | 40 | sync | 1,185.7 | 1.00 | 1,252.3 | 1.07 | 1,220.3 | 1.08 |
| rm | 40 | aio | 1,178.1 | 0.97 | 1,286.6 | 1.11 | 1,233.5 | 1.05 |
| find | 8 | sync | 7,162.6 | 0.94 | 7,444.4 | 0.98 | 7,864.2 | 1.01 |
| find | 8 | aio | 7,005.5 | 0.88 | 8,370.8 | 1.17 | 7,855.1 | 1.07 |
| find | 40 | sync | 7,174.4 | 0.94 | 8,575.9 | 1.13 | 7,975.1 | 1.15 |
| find | 40 | aio | 8,312.9 | 1.08 | 8,414.8 | 1.02 | 6,950.1 | 0.96 |
| info | 8 | sync | 595.3 | 1.11 | 606.8 | 1.09 | 580.5 | 1.00 |
| info | 8 | aio | 587.0 | 1.11 | 587.2 | 1.14 | 636.2 | 1.14 |
| info | 40 | sync | 927.7 | 1.05 | 845.5 | 1.06 | 1,816.6 | 1.01 |
| info | 40 | aio | 833.9 | 1.06 | 774.1 | 1.05 | 1,821.3 | 1.11 |

### One object

8 MiB blocks, in MiB/s:

| Scale | Operation | Workers | Pool | API | Python 3.12 | vs 11-15 | Python 3.15 | vs 11-15 | Python 3.15t | vs 11-15 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| small | read | 8 | 10 | sync |  |  | 294 | 1.10 | 318 | 0.97 |
| small | read | 8 | 10 | aio |  |  | 303 | 1.13 | 303 | 2.05 |
| small | read | 8 | 40 | sync |  |  | 293 | 1.06 | 339 | 1.14 |
| small | read | 8 | 40 | aio |  |  | 210 | 0.75 | 299 | 0.98 |
| small | read | 40 | 10 | sync |  |  | 290 | 1.00 | 304 | 0.92 |
| small | read | 40 | 10 | aio |  |  | 304 | 1.09 | 313 | 1.03 |
| small | read | 40 | 40 | sync |  |  | 298 | 1.13 | 295 | 1.06 |
| small | read | 40 | 40 | aio |  |  | 303 | 1.02 | 327 | 1.05 |
| small | get | 8 | 10 | sync | 312 | 0.97 | 304 | 1.05 | 300 | 1.05 |
| small | get | 8 | 10 | aio | 358 | 1.24 | 298 | 1.04 | 314 | 2.04 |
| small | get | 8 | 40 | sync | 333 | 1.01 | 312 | 1.05 | 209 | 0.71 |
| small | get | 8 | 40 | aio | 350 | 1.14 | 298 | 1.07 | 320 | 1.00 |
| small | get | 40 | 10 | sync | 335 | 1.02 | 305 | 1.04 | 333 | 1.14 |
| small | get | 40 | 10 | aio | 318 | 1.05 | 305 | 1.10 | 318 | 0.99 |
| small | get | 40 | 40 | sync | 351 | 1.13 | 296 | 1.12 | 314 | 1.20 |
| small | get | 40 | 40 | aio | 345 | 1.49 | 296 | 1.06 | 332 | 1.02 |
| small | write | 8 | 10 | sync |  |  | 171 | 1.02 | 188 | 1.05 |
| small | write | 8 | 10 | aio |  |  | 160 | 0.90 | 179 | 0.97 |
| small | write | 8 | 40 | sync |  |  | 176 | 1.06 | 174 | 0.94 |
| small | write | 8 | 40 | aio |  |  | 172 | 1.00 | 167 | 0.91 |
| small | write | 40 | 10 | sync |  |  | 172 | 0.99 | 186 | 1.04 |
| small | write | 40 | 10 | aio |  |  | 173 | 1.00 | 162 | 0.98 |
| small | write | 40 | 40 | sync |  |  | 175 | 1.04 | 182 | 1.07 |
| small | write | 40 | 40 | aio |  |  | 182 | 1.11 | 184 | 1.06 |
| small | put | 8 | 10 | sync |  |  | 176 | 1.08 | 187 | 1.09 |
| small | put | 8 | 10 | aio |  |  | 148 | 0.84 | 169 | 1.18 |
| small | put | 8 | 40 | sync |  |  | 181 | 1.21 | 183 | 1.12 |
| small | put | 8 | 40 | aio |  |  | 157 | 0.95 | 178 | 1.03 |
| small | put | 40 | 10 | sync |  |  | 185 | 1.12 | 178 | 1.02 |
| small | put | 40 | 10 | aio |  |  | 184 | 1.03 | 165 | 1.02 |
| small | put | 40 | 40 | sync |  |  | 166 | 0.98 | 171 | 0.97 |
| small | put | 40 | 40 | aio |  |  | 185 | 1.08 | 189 | 1.17 |
| medium | read | 8 | 10 | sync |  |  | 444 | 1.06 | 467 | 1.02 |
| medium | read | 8 | 10 | aio |  |  | 434 | 0.99 | 469 | 1.03 |
| medium | read | 8 | 40 | sync |  |  | 431 | 0.98 | 492 | 1.12 |
| medium | read | 8 | 40 | aio |  |  | 428 | 1.00 | 479 | 1.01 |
| medium | read | 40 | 10 | sync |  |  | 438 | 1.00 | 622 | 0.92 |
| medium | read | 40 | 10 | aio |  |  | 426 | 1.03 | 557 | 0.94 |
| medium | read | 40 | 40 | sync |  |  | 423 | 0.99 | 669 | 0.96 |
| medium | read | 40 | 40 | aio |  |  | 431 | 1.01 | 638 | 0.97 |
| medium | get | 8 | 10 | sync | 377 | 0.90 | 407 | 1.01 | 480 | 1.00 |
| medium | get | 8 | 10 | aio | 434 | 1.03 | 407 | 1.00 | 469 | 1.16 |
| medium | get | 8 | 40 | sync | 433 | 0.98 | 387 | 0.96 | 485 | 1.07 |
| medium | get | 8 | 40 | aio | 432 | 1.02 | 419 | 1.13 | 441 | 0.95 |
| medium | get | 40 | 10 | sync | 542 | 1.03 | 446 | 1.02 | 682 | 1.10 |
| medium | get | 40 | 10 | aio | 494 | 0.88 | 429 | 1.02 | 621 | 0.91 |
| medium | get | 40 | 40 | sync | 585 | 1.00 | 432 | 0.96 | 694 | 1.13 |
| medium | get | 40 | 40 | aio | 572 | 1.02 | 453 | 1.02 | 531 | 0.80 |
| medium | write | 8 | 10 | sync |  |  | 364 | 1.01 | 384 | 1.07 |
| medium | write | 8 | 10 | aio |  |  | 364 | 1.01 | 382 | 1.01 |
| medium | write | 8 | 40 | sync |  |  | 374 | 1.12 | 373 | 1.03 |
| medium | write | 8 | 40 | aio |  |  | 369 | 1.00 | 388 | 1.01 |
| medium | write | 40 | 10 | sync |  |  | 498 | 1.08 | 522 | 1.06 |
| medium | write | 40 | 10 | aio |  |  | 472 | 0.92 | 525 | 1.04 |
| medium | write | 40 | 40 | sync |  |  | 484 | 1.02 | 517 | 1.08 |
| medium | write | 40 | 40 | aio |  |  | 484 | 1.06 | 511 | 1.03 |
| medium | put | 8 | 10 | sync |  |  | 365 | 1.00 | 375 | 1.05 |
| medium | put | 8 | 10 | aio |  |  | 370 | 1.04 | 358 | 0.98 |
| medium | put | 8 | 40 | sync |  |  | 374 | 1.03 | 389 | 1.05 |
| medium | put | 8 | 40 | aio |  |  | 379 | 1.11 | 375 | 1.03 |
| medium | put | 40 | 10 | sync |  |  | 484 | 0.99 | 518 | 1.02 |
| medium | put | 40 | 10 | aio |  |  | 514 | 1.04 | 496 | 1.13 |
| medium | put | 40 | 40 | sync |  |  | 482 | 0.97 | 488 | 1.01 |
| medium | put | 40 | 40 | aio |  |  | 496 | 1.07 | 493 | 1.05 |
| large | read | 8 | 10 | sync |  |  | 518 | 1.00 | 559 | 1.02 |
| large | read | 8 | 10 | aio |  |  | 515 | 1.00 | 556 | 1.02 |
| large | read | 8 | 40 | sync |  |  | 517 | 1.01 | 553 | 1.01 |
| large | read | 8 | 40 | aio |  |  | 521 | 1.01 | 559 | 1.01 |
| large | read | 40 | 10 | sync |  |  | 551 | 0.99 | 1,223 | 1.04 |
| large | read | 40 | 10 | aio |  |  | 552 | 0.97 | 1,210 | 1.07 |
| large | read | 40 | 40 | sync |  |  | 544 | 0.99 | 1,213 | 1.00 |
| large | read | 40 | 40 | aio |  |  | 561 | 0.91 | 1,211 | 1.00 |
| large | get | 8 | 10 | sync | 480 | 1.01 | 460 | 1.01 | 543 | 1.01 |
| large | get | 8 | 10 | aio | 467 | 1.03 | 458 | 0.99 | 543 | 1.12 |
| large | get | 8 | 40 | sync | 488 | 1.04 | 459 | 1.11 | 541 | 1.06 |
| large | get | 8 | 40 | aio | 474 | 1.01 | 470 | 1.02 | 544 | 1.08 |
| large | get | 40 | 10 | sync | 621 | 1.04 | 513 | 0.99 | 846 | 1.10 |
| large | get | 40 | 10 | aio | 583 | 1.00 | 523 | 1.01 | 849 | 1.12 |
| large | get | 40 | 40 | sync | 585 | 0.95 | 544 | 0.98 | 1,066 | 1.02 |
| large | get | 40 | 40 | aio | 591 | 0.98 | 540 | 1.03 | 1,040 | 1.00 |
| large | write | 8 | 10 | sync |  |  | 532 | 1.01 | 556 | 1.09 |
| large | write | 8 | 10 | aio |  |  | 539 | 1.04 | 553 | 1.07 |
| large | write | 8 | 40 | sync |  |  | 546 | 1.08 | 548 | 1.07 |
| large | write | 8 | 40 | aio |  |  | 543 | 1.07 | 557 | 1.08 |
| large | write | 40 | 10 | sync |  |  | 836 | 0.98 | 1,180 | 0.98 |
| large | write | 40 | 10 | aio |  |  | 837 | 1.02 | 1,249 | 1.04 |
| large | write | 40 | 40 | sync |  |  | 852 | 1.04 | 1,233 | 1.02 |
| large | write | 40 | 40 | aio |  |  | 854 | 1.05 | 1,164 | 1.02 |
| large | put | 8 | 10 | sync |  |  | 543 | 1.04 | 544 | 1.09 |
| large | put | 8 | 10 | aio |  |  | 552 | 1.06 | 546 | 1.08 |
| large | put | 8 | 40 | sync |  |  | 550 | 1.10 | 539 | 1.03 |
| large | put | 8 | 40 | aio |  |  | 550 | 1.07 | 543 | 1.06 |
| large | put | 40 | 10 | sync |  |  | 851 | 1.01 | 1,144 | 0.98 |
| large | put | 40 | 10 | aio |  |  | 834 | 0.99 | 1,181 | 1.02 |
| large | put | 40 | 40 | sync |  |  | 853 | 1.03 | 1,223 | 1.06 |
| large | put | 40 | 40 | aio |  |  | 830 | 1.00 | 1,162 | 1.01 |
