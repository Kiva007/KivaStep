import base64
import copy
import unittest
from unittest.mock import patch

import media_validation as m


def chat(*blocks, model="step-5"):
    return {"model": model, "messages": [{"role": "user", "content": list(blocks)}]}


def ref(kind, url):
    return {"type": kind + "_url", kind + "_url": {"url": url}}


def inline(kind, mime, data):
    return ref(kind, "data:" + mime + ";base64," + base64.b64encode(data).decode())


GIF_HEAD = b"GIF89a\1\0\1\0\x80\0\0\0\0\0\xff\xff\xff"
GIF_FRAME = b",\0\0\0\0\1\0\1\0\0\2\2\x44\1\0"
GIF = GIF_HEAD + GIF_FRAME + b";"


class Media(unittest.TestCase):
    def test_text_tools_and_input_untouched(self):
        p = chat({"type": "text", "text": "image_url"}, model="step-3.5-flash")
        p["tools"] = [{"function": {"type": "image_url", "url": "file:///local"}}]
        original = copy.deepcopy(p)
        self.assertEqual(m.validate_media(p), m.MediaSummary(0, 0, 0, 0, 0))
        self.assertEqual(p, original)

    def test_image_boundaries_across_messages(self):
        image = ref("image", "https://cdn.example/signed?sig=a%2Bb")
        for model in sorted(m.MEDIA_MODELS):
            p = chat(*([image] * 30), model=model)
            p["messages"].append({"role": "user", "content": [image] * 30})
            with self.subTest(model=model):
                self.assertEqual(m.validate_media(p), m.MediaSummary(60, 0, 0, 60, 0))
                p["messages"][1]["content"].append(image)
                with self.assertRaisesRegex(m.MediaError, "^media_too_many_images$"):
                    m.validate_media(p)

    def test_unsupported_model(self):
        with self.assertRaisesRegex(m.MediaError, "^media_model_unsupported$"):
            m.validate_media(chat(ref("image", "https://example.com/a"), model="step-3.5-flash"))

    def test_single_video_and_image_mix(self):
        v = ref("video", "https://example.com/signed")
        i = ref("image", "https://example.com/asset?name=foo.png")
        self.assertEqual(m.validate_media(chat(v, i)), m.MediaSummary(1, 1, 0, 2, 0))
        with self.assertRaisesRegex(m.MediaError, "^media_too_many_videos$"):
            m.validate_media(chat(v, v))

    def test_inline_types_and_bytes(self):
        blocks = [
            inline("image", "image/jpeg", b"\xff\xd8\xff\xd9"),
            inline("image", "image/png", b"\x89PNG\r\n\x1a\n"),
            inline("image", "image/webp", b"RIFFxxxxWEBP"),
            inline("image", "image/gif", GIF),
            inline("video", "video/mp4", b"video bytes"),
        ]
        for b in blocks[:-1]:
            self.assertGreater(m.validate_media(chat(b)).inline_bytes, 0)
        for mime in ("video/mp4", "video/quicktime", "video/x-matroska"):
            self.assertEqual(m.validate_media(chat(inline("video", mime, b"x"))).inline_bytes, 1)

    def test_animated_invalid_and_spoofed_images(self):
        with self.assertRaisesRegex(m.MediaError, "^media_animated_gif$"):
            m.validate_media(chat(inline("image", "image/gif", GIF_HEAD + GIF_FRAME * 2 + b";")))
        for mime, data in (("image/gif", GIF[:-1]), ("image/png", GIF), ("image/webp", b"RIFF"),
                           ("image/jpeg", b"\xff")):
            with self.subTest(mime=mime), self.assertRaisesRegex(m.MediaError, "^media_inline_format_mismatch$"):
                m.validate_media(chat(inline("image", mime, data)))

    def test_bad_reference_type_and_base64(self):
        for url in ("javascript:x", "file:///etc/path", "https://ua:p@cdn.example/a",
                    "https://cdn.example:0/path", "https://x.example/ x", "https:///abc",
                    "http://[bad]:0", "data:image/png,hello", ""):
            with self.subTest(url=url), self.assertRaisesRegex(m.MediaError, "^media_invalid_reference$"):
                m.validate_media(chat(ref("image", url)))
        with self.assertRaisesRegex(m.MediaError, "^media_invalid_base64$"):
            m.validate_media(chat(ref("image", "data:image/png;base64,???")))
        with self.assertRaisesRegex(m.MediaError, "^media_format_unsupported$"):
            m.validate_media(chat(inline("image", "image/svg+xml", b"<svg/>")))

    def test_byte_limits_before_and_after_decode(self):
        with patch.object(m, "MAX_INLINE_BYTES", 8):
            self.assertEqual(m.validate_media(chat(inline("video", "video/mp4", b"x" * 8))).inline_bytes, 8)
            for num in (9, 12):
                with self.subTest(num=num), self.assertRaisesRegex(m.MediaError, "^media_inline_too_large$"):
                    m.validate_media(chat(inline("video", "video/mp4", b"x" * num)))

    def test_aggregate_inline_limit(self):
        with patch.object(m, "MAX_INLINE_BYTES", 16):
            image = inline("image", "image/png", b"\x89PNG\r\n\x1a\n")
            self.assertEqual(m.validate_media(chat(image, image)).inline_bytes, 16)
            with self.assertRaisesRegex(m.MediaError, "^media_inline_too_large$"):
                m.validate_media(chat(image, image, image))

    def test_stepfile_member_ownership_and_syntax(self):
        p = chat(ref("image", "stepfile://file_ABC-123"))
        for assets in (None, {}, {"file_ABC-123": "video"}):
            with self.assertRaisesRegex(m.MediaError, "^media_file_not_available$"):
                m.validate_media(p, owned_stepfiles=assets)
        self.assertEqual(m.validate_media(p, owned_stepfiles={"file_ABC-123": "image"}).stepfiles, 1)
        for url in ("stepfile://file_ABC-123?x=y", "stepfile://file_ABC-123/path",
                    "stepfile://", "stepfile://file%5f1", "stepfile://user@file-a"):
            with self.subTest(url=url), self.assertRaisesRegex(m.MediaError, "^media_invalid_reference$"):
                m.validate_media(chat(ref("image", url)))

    def test_messages_native_and_nested_tool_result(self):
        image = {"type": "image", "source": {"type": "url", "url": "https://cdn.example/image"}}
        local = {"type": "image", "source": {"type": "base64", "media_type": "image/gif",
                                            "data": base64.b64encode(GIF).decode()}}
        p = chat(image, {"type": "tool_result", "content": [local]})
        self.assertEqual(m.validate_media(p, protocol="messages"), m.MediaSummary(2, 0, len(GIF), 1, 0))
        p = chat({"type": "tool_result", "content": [image] * 61})
        with self.assertRaisesRegex(m.MediaError, "^media_too_many_images$"):
            m.validate_media(p, protocol="messages")
        with self.assertRaisesRegex(m.MediaError, "^media_protocol_unsupported$"):
            m.validate_media(chat({"type": "video"}), protocol="messages")


if __name__ == "__main__":
    unittest.main()
