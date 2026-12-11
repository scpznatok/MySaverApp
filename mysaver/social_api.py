from __future__ import annotations

import re
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import aiohttp

from .config import Config
from .model import MediaError, Request, Result

if TYPE_CHECKING:
    from .providers import Fetcher

THREADS_API = "https://graph.threads.com/v1.0/"
BLUESKY_API = "https://public.api.bsky.app/xrpc/"


async def read_api(
    client: aiohttp.ClientSession,
    url: str,
    params: dict[str, str],
    headers: dict[str, str] | None = None,
) -> dict[str, Any]:
    try:
        async with client.get(url, params=params, headers=headers, allow_redirects=False) as response:
            if response.status in {401, 403}:
                raise MediaError("access", "Платформа не дозволила доступ до публікації.")
            if response.status == 429:
                raise MediaError("rate_limit", "Провайдер просить зачекати.")
            if response.status != 200:
                raise MediaError("metadata", "Публікація недоступна через API.", True)
            result: dict[str, Any] = await response.json()
            return result
    except (aiohttp.ClientError, TimeoutError, ValueError) as exc:
        raise MediaError("remote_network", "API платформи зараз недоступний.", True) from exc


class Threads:
    name = "Threads"

    def __init__(self, config: Config, fetcher: Fetcher):
        self.config = config
        self.fetcher = fetcher

    def supports(self, request: Request) -> bool:
        return (
            bool(self.config.threads_token)
            and request.platform == "threads"
            and request.action == "post"
            and re.fullmatch(
                r"/@[A-Za-z0-9_.]{1,30}/post/[A-Za-z0-9_-]{3,64}",
                urlsplit(request.source).path,
            )
            is not None
        )

    async def fetch(self, request: Request, directory: Path) -> Result:
        profile, _, shortcode = urlsplit(request.source).path.strip("/").split("/")
        headers = {"Authorization": f"Bearer {self.config.threads_token}"}
        params = {
            "username": profile[1:],
            "limit": "25",
            "fields": "id,media_type,media_url,permalink,shortcode,username,gif_url,children",
        }
        post = None
        seen: set[str] = set()
        while True:
            page = await read_api(self.fetcher.public, THREADS_API + "profile_posts", params, headers)
            post = next(
                (
                    item
                    for item in page.get("data", [])
                    if item.get("shortcode") == shortcode
                    and item.get("permalink")
                    and str(item.get("username", "")).casefold() == profile[1:].casefold()
                ),
                None,
            )
            if post is not None:
                break
            paging = page.get("paging") or {}
            after = (paging.get("cursors") or {}).get("after")
            if not paging.get("next") or not isinstance(after, str):
                break
            if after in seen:
                raise MediaError("pagination", "Threads API повторив сторінку.")
            seen.add(after)
            params["after"] = after
        if post is None:
            raise MediaError("threads_post", "Threads API не повернув цей публічний допис.")
        if post.get("media_type") == "CAROUSEL_ALBUM":
            children = (post.get("children") or {}).get("data", [])
            urls = []
            if len(children) > self.config.batch:
                raise MediaError("batch_size", "У каруселі забагато файлів для одного завдання.")
            for child in children:
                media_id = str(child.get("id", ""))
                if not media_id.isascii() or not media_id.isdigit():
                    raise MediaError("threads_media", "API повернув неповну карусель.")
                media = await read_api(
                    self.fetcher.public,
                    THREADS_API + media_id,
                    {"fields": "media_type,media_url"},
                    headers,
                )
                if not media.get("media_url"):
                    raise MediaError("threads_media", "Один із файлів цієї каруселі недоступний.")
                urls.append(media["media_url"])
        else:
            url = post.get("media_url") or post.get("gif_url")
            urls = [url] if url else []
        if not urls:
            raise MediaError("threads_media", "У цьому дописі немає доступного медіа.")
        budget = self.config.max_upload * 2
        files = []
        for index, url in enumerate(urls, 1):
            item = await self.fetcher.file(
                url, directory, f"threads-{index:02d}", min(budget, self.config.max_upload)
            )
            budget -= item.path.stat().st_size
            files.append(item)
        return Result(tuple(files))


class Bluesky:
    name = "Bluesky"

    def __init__(self, config: Config, fetcher: Fetcher):
        self.config = config
        self.fetcher = fetcher

    def supports(self, request: Request) -> bool:
        return (
            request.platform == "bluesky"
            and request.action == "photos"
            and re.fullmatch(
                r"/profile/[A-Za-z0-9.:-]{1,255}/post/[A-Za-z0-9_-]{3,64}",
                urlsplit(request.source).path,
            )
            is not None
        )

    async def fetch(self, request: Request, directory: Path) -> Result:
        _, account, _, slug = urlsplit(request.source).path.strip("/").split("/")
        if not account.startswith("did:"):
            identity = await read_api(
                self.fetcher.public,
                BLUESKY_API + "com.atproto.identity.resolveHandle",
                {"handle": account},
            )
            account = identity.get("did", "")
        if not re.fullmatch(r"did:[A-Za-z0-9.:-]+", account):
            raise MediaError("bluesky_identity", "Не вдалося знайти автора цього допису.", True)
        uri = f"at://{account}/app.bsky.feed.post/{slug}"
        payload = await read_api(
            self.fetcher.public,
            BLUESKY_API + "app.bsky.feed.getPostThread",
            {"uri": uri, "depth": "0", "parentHeight": "0"},
        )
        post = (payload.get("thread") or {}).get("post") or {}
        embed = post.get("embed") or {}
        if embed.get("$type") == "app.bsky.embed.recordWithMedia#view":
            embed = embed.get("media") or {}
        if post.get("uri") != uri or embed.get("$type") != "app.bsky.embed.images#view":
            raise MediaError("no_images", "У дописі немає доступних фото.", True)
        return Result(
            tuple(
                [
                    await self.fetcher.file(
                        image["fullsize"], directory, f"bluesky-{index:02d}", self.config.max_upload
                    )
                    for index, image in enumerate(embed.get("images", [])[:4], 1)
                ]
            )
        )


class InstagramOwner:
    """Read authorized account media from Meta, not from a personal browser session."""

    name = "Instagram"

    def __init__(self, config: Config, fetcher: Fetcher):
        self.config = config
        self.fetcher = fetcher

    def supports(self, request: Request) -> bool:
        if not (
            self.config.instagram_token
            and self.config.instagram_owner
            and re.fullmatch(r"v[0-9]{1,2}\.0", self.config.instagram_graph_version)
            and request.platform == "instagram"
        ):
            return False
        path = urlsplit(request.source).path.strip("/").split("/")
        owner = self.config.instagram_owner
        if request.action == "story":
            return (
                len(path) in (2, 3)
                and path[:2] == ["stories", owner]
                and (len(path) == 2 or path[2].isdigit())
            )
        return request.action in {"avatar", "profile_posts"} and path == [owner]

    async def fetch(self, request: Request, directory: Path) -> Result:
        # Shared/group/inline requests never unlock owner-authenticated content.
        if not self.supports(request) or request.scope not in {
            f"instagram-owner:{uid}" for uid in self.config.admins
        }:
            raise MediaError("access", "Ця дія доступна власнику в приватному чаті.")
        base = "https://graph.instagram.com/" + self.config.instagram_graph_version + "/"
        headers = {"Authorization": "Bearer " + self.config.instagram_token}
        profile = await read_api(
            self.fetcher.public, base + "me", {"fields": "user_id,username,profile_picture_url"}, headers
        )
        uid = str(profile.get("user_id") or "")
        if (
            not uid.isascii()
            or not uid.isdigit()
            or str(profile.get("username", "")).lower() != self.config.instagram_owner
        ):
            raise MediaError("identity", "Токен не належить вказаному профілю.")
        urls: list[str] = []
        if request.action == "avatar":
            if url := profile.get("profile_picture_url"):
                urls.append(url)
        else:
            target = urlsplit(request.source).path.strip("/").split("/")
            wanted = target[2] if request.action == "story" and len(target) == 3 else ""
            edge = "stories" if request.action == "story" else "media"
            params = {
                "fields": "id,media_type,media_url,permalink,children{media_url}",
                "limit": str(self.config.batch),
            }
            seen: set[str] = set()
            while True:
                data = await read_api(self.fetcher.public, base + uid + "/" + edge, params, headers)
                for row in data.get("data", []):
                    if (
                        wanted
                        and str(row.get("id")) != wanted
                        and (urlsplit(str(row.get("permalink") or "")).path.strip("/") != "/".join(target))
                    ):
                        continue
                    if row.get("media_type") == "CAROUSEL_ALBUM":
                        for child in (row.get("children") or {}).get("data", []):
                            if child.get("media_url"):
                                urls.append(child["media_url"])
                    elif row.get("media_url"):
                        urls.append(row["media_url"])
                    if len(urls) >= self.config.batch:
                        break
                paging = data.get("paging") or {}
                after = (paging.get("cursors") or {}).get("after")
                if (
                    (wanted and urls)
                    or len(urls) >= self.config.batch
                    or not paging.get("next")
                    or not isinstance(after, str)
                ):
                    break
                if after in seen:
                    raise MediaError("pagination", "Meta повторила сторінку.")
                seen.add(after)
                params["after"] = after
        if not urls:
            raise MediaError("empty", "Meta не повернула доступних файлів для цього посилання.")
        files = []
        budget = self.config.max_upload * 2
        for pos, url in enumerate(urls[: self.config.batch], 1):
            item = await self.fetcher.file(
                url, directory, f"instagram-{pos:03d}", min(self.config.max_upload, budget)
            )
            budget -= item.path.stat().st_size
            files.append(item)
        return Result(tuple(files))
