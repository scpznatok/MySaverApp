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
        for _ in range(3):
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
