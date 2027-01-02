from supabase import Client


def fetch_users(supabase: Client) -> list[str]:
    """Return the list of Letterboxd usernames the refresh pipeline should run for.

    Every Users row, Discord member or not: non-Discord profiles are compared
    against on bpdiscord, so their data must stay as fresh as everyone else's.
    The Stats audience gate (is_discord) is applied by bpdiscord's reads.

    Whitespace-trims each username and drops empty/None entries. letterboxdpy
    rejects anything that doesn't match ^[A-Za-z0-9_]+$, so a stray leading/
    trailing space (including unicode whitespace like NBSP) would crash phase 1
    with "AssertionError: Invalid username". Trimming here is the central
    chokepoint — every downstream caller gets clean values.
    """
    resp = (
        supabase.table("Users")
        .select("lbusername")
        .execute()
    )
    return _clean(resp.data)


def fetch_discord_members(supabase: Client) -> list[str]:
    """Usernames with is_discord = true, sorted and unique: the diary audience.

    Non-Discord profiles count nowhere in Wrapped, so their diaries are never synced.
    """
    resp = supabase.table("Users").select("lbusername").eq("is_discord", True).execute()
    return sorted(set(_clean(resp.data)))


def _clean(rows: list[dict] | None) -> list[str]:
    cleaned: list[str] = []
    for row in rows or []:
        trimmed = (row.get("lbusername") or "").strip()
        if trimmed:
            cleaned.append(trimmed)
    return cleaned
