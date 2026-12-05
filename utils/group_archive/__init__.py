"""Asynchronous group archive writer package (Task 8).

Provides:
* :mod:`utils.group_archive.repository` -- aiosqlite-backed durable store.
* :mod:`utils.group_archive.service` -- async consumer that drains the
  durable archive queue into the repository.
"""
