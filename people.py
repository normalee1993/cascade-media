"""Who is who: Jellyfin accounts, the person behind the Trakt account, Seerr numbers.

Everything is cached for ten minutes. None means "could not be read", which is
never the same as "nobody".
"""


def norm(user_id):
    """A Jellyfin user id the way we store it: lower case, no dashes."""
    raise NotImplementedError


def owner(api, session=None):
    """(ok, id): the Jellyfin id behind AI_PROFILE_JELLYFIN_USER (a name or an id).
    (True, None) if the setting is empty, (False, None) if it could not be resolved."""
    raise NotImplementedError


def seerr_numbers(api, session=None):
    """{"container": number, "people": {jellyfin id: number}} from Seerr, or None.

    The container's number is SEERR_USER_ID, or the owner of the API key when
    that is 0 or empty."""
    raise NotImplementedError


def tag_number(label):
    """The Seerr number a request tag starts with ('3-name', '3 - name'), or None."""
    raise NotImplementedError
