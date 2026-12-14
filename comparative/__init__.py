"""Isolated comparative evaluation: lightweight competing data-skipping baselines.

Nothing here changes CertSkip; the baselines only decide which row groups to read and
then hand the survivors to the same native execution path CertSkip uses.
"""
