import json
import os
import re
import sys
from itertools import islice
from urllib.parse import urlsplit

import instaloader


def main() -> None:
    action, url, count = sys.argv[1:]
    route = urlsplit(url).path.strip("/").split("/")
    if action == "avatar":
        username = route[0]
    elif len(route) > 1:
        username = route[1]
    else:
        raise ValueError("Missing Instagram target")
    if not re.fullmatch(r"[A-Za-z0-9_.]{1,30}", username):
        raise ValueError("Invalid Instagram target")
    loader = instaloader.Instaloader(quiet=True, max_connection_attempts=1, request_timeout=12)
    try:
        user = os.getenv("INSTAGRAM_LOGIN", "")
        session = os.getenv("INSTAGRAM_SESSION_FILE", "")
        if action == "story":
            if not (user and session):
                raise ValueError("Instagram session not configured")
            loader.load_session_from_file(user, session)
        if action == "avatar":
            profile = instaloader.Profile.from_username(loader.context, username)
            result = {
                "private": profile.is_private,
                "urls": [profile.profile_pic_url] if not profile.is_private else [],
            }
        elif username == "highlights" and len(route) == 3 and route[2].isdigit():
            reel_id = "highlight:" + route[2]
            response = loader.context.get_iphone_json(
                "api/v1/feed/reels_media/",
                {"reel_ids": reel_id},
            )
            highlight = response["reels"][reel_id]
            profile = instaloader.Profile.from_id(loader.context, int(highlight["user"]["pk"]))
            urls = []
            if not profile.is_private:
                for item in highlight["items"][: int(count)]:
                    sources = item.get("video_versions") or item["image_versions2"]["candidates"]
                    urls.append(sources[0]["url"])
            result = {"private": profile.is_private, "urls": urls}
        else:
            profile = instaloader.Profile.from_username(loader.context, username)
            story_id = route[2] if len(route) > 2 else ""
            items = (
                item
                for story in loader.get_stories([profile.userid])
                for item in story.get_items()
                if not story_id or str(item.mediaid) == story_id
            )
            result = {
                "private": profile.is_private,
                "urls": [item.video_url if item.is_video else item.url for item in islice(items, int(count))]
                if not profile.is_private
                else [],
            }
        print(json.dumps(result))
    finally:
        loader.close()


if __name__ == "__main__":
    main()
