from contextlib import redirect_stdout
import datetime as dt
import io
import json
import os
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import qq


def make_group_msg(seq: int, msg_time: int, text: str, sender_id: int = 1001, nickname: str = "Alice", card: str = "") -> dict:
    return {
        "time": msg_time,
        "message_type": "group",
        "message_id": 100000 + seq,
        "message_seq": seq,
        "group_id": 9999,
        "user_id": sender_id,
        "message": [{"type": "text", "data": {"text": text}}],
        "raw_message": text,
        "sender": {"user_id": sender_id, "nickname": nickname, "card": card},
    }


def make_private_msg(mid: int, seq: int, msg_time: int, text: str, sender_id: int, nickname: str = "User") -> dict:
    return {
        "time": msg_time,
        "message_type": "private",
        "message_id": mid,
        "message_seq": seq,
        "user_id": sender_id,
        "message": [{"type": "text", "data": {"text": text}}],
        "raw_message": text,
        "sender": {"user_id": sender_id, "nickname": nickname},
    }


class TestQQCli(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.TemporaryDirectory()
        self.db_path = os.path.join(self.tmpdir.name, "qq_cache.db")
        self.conn = qq.open_cache_db(self.db_path)

    def tearDown(self):
        self.conn.close()
        self.tmpdir.cleanup()

    def test_initial_sync_cache_hit_and_incremental_bridge(self):
        msgs = [make_group_msg(i, 1700000000 + i, f"msg-{i}") for i in range(1, 61)]
        calls = []

        def fake_onebot(endpoint, payload):
            calls.append((endpoint, dict(payload)))
            self.assertEqual(endpoint, "/get_group_msg_history")
            cnt = payload["count"]
            mid = payload.get("message_id", 0)
            if mid == 0:
                return {"status": "ok", "retcode": 0, "data": {"messages": msgs[-cnt:]}}
            idx = next(i for i, m in enumerate(msgs) if m["message_id"] == mid)
            start = max(0, idx - cnt + 1)
            return {"status": "ok", "retcode": 0, "data": {"messages": msgs[start : idx + 1]}}

        with patch.object(qq, "call_onebot", side_effect=fake_onebot):
            # 1) Initial sync: 1 API call
            info1 = qq.sync_chat_history(self.conn, "group", 9999, need_count=20, page_size=20, delay_secs=0.0, refresh_ttl=15)
            self.assertEqual(info1["api_calls"], 1)
            rows1, _ = qq.query_cached_history(self.conn, "group", 9999, limit=20)
            self.assertEqual([r["message_seq"] for r in rows1], list(range(41, 61)))

            # 2) Immediate repeat within TTL: 0 API calls
            info2 = qq.sync_chat_history(self.conn, "group", 9999, need_count=20, page_size=20, delay_secs=0.0, refresh_ttl=15)
            self.assertEqual(info2["api_calls"], 0)
            self.assertTrue(info2["from_cache"])

            # 3) Expire TTL and add 3 new messages -> overlaps 44..60, 1 API call
            self.conn.execute("UPDATE sync_state SET last_sync_at = 0 WHERE chat_type='group' AND chat_id=9999")
            self.conn.commit()
            for i in range(61, 64):
                msgs.append(make_group_msg(i, 1700000000 + i, f"msg-{i}"))
            info3 = qq.sync_chat_history(self.conn, "group", 9999, need_count=23, page_size=20, delay_secs=0.0, refresh_ttl=15)
            self.assertEqual(info3["api_calls"], 1)
            self.assertEqual(info3["state"]["oldest_msg_id"], 100041)
            self.assertEqual(info3["state"]["newest_msg_id"], 100063)

            # 4) Expire TTL and add 25 new messages with page_size=10 -> bridges 3 pages back to 100063
            self.conn.execute("UPDATE sync_state SET last_sync_at = 0 WHERE chat_type='group' AND chat_id=9999")
            self.conn.commit()
            for i in range(64, 89):
                msgs.append(make_group_msg(i, 1700000000 + i, f"msg-{i}"))
            info4 = qq.sync_chat_history(self.conn, "group", 9999, need_count=30, page_size=10, delay_secs=0.0, refresh_ttl=15)
            self.assertEqual(info4["api_calls"], 3)
            self.assertEqual(info4["state"]["oldest_msg_id"], 100041)
            self.assertEqual(info4["state"]["newest_msg_id"], 100088)

    def test_walk_backward_pagination_and_reached_oldest(self):
        msgs = [make_group_msg(i, 1700000000 + i, f"old-{i}") for i in range(1, 46)]

        def fake_onebot(endpoint, payload):
            cnt = payload["count"]
            mid = payload.get("message_id", 0)
            if mid == 0:
                return {"status": "ok", "retcode": 0, "data": {"messages": msgs[-cnt:]}}
            idx = next(i for i, m in enumerate(msgs) if m["message_id"] == mid)
            start = max(0, idx - cnt + 1)
            return {"status": "ok", "retcode": 0, "data": {"messages": msgs[start : idx + 1]}}

        with patch.object(qq, "call_onebot", side_effect=fake_onebot):
            info1 = qq.sync_chat_history(self.conn, "group", 9999, need_count=15, page_size=15, delay_secs=0.0)
            self.assertEqual(info1["api_calls"], 1)
            self.assertFalse(info1["reached_oldest"])

            # Ask for 100 -> walks back 2 pages (16..30, 1..15) and then hits end
            info2 = qq.sync_chat_history(self.conn, "group", 9999, need_count=100, page_size=15, max_pages=10, delay_secs=0.0)
            self.assertTrue(info2["reached_oldest"])
            rows, has_more = qq.query_cached_history(self.conn, "group", 9999, limit=100)
            self.assertEqual(len(rows), 45)
            self.assertEqual([r["message_seq"] for r in rows], list(range(1, 46)))
            self.assertFalse(has_more)

    def test_private_non_monotonic_seq_ordering(self):
        # Peer seqs ~61575, self seqs ~27859, plus same-second multi-page anchor overlap
        all_msgs = [
            make_private_msg(-10, 61570, 1700000200, "p1-same-sec-oldest", 200001),
            make_private_msg(-11, 27850, 1700000200, "p2-same-sec-self", 900001),
            make_private_msg(-12, 61575, 1700000200, "p3-same-sec-anchor", 200001),
            make_private_msg(-13, 27859, 1700000201, "p4-next-sec-self", 900001),
            make_private_msg(-14, 61576, 1700000202, "p5-latest-peer", 200001),
        ]

        def fake_onebot(endpoint, payload):
            self.assertEqual(endpoint, "/get_friend_msg_history")
            cnt = payload["count"]
            mid = payload.get("message_id", 0)
            if mid == 0:
                return {"status": "ok", "retcode": 0, "data": {"messages": all_msgs[-cnt:]}}
            idx = next(i for i, m in enumerate(all_msgs) if m["message_id"] == mid)
            start = max(0, idx - cnt + 1)
            return {"status": "ok", "retcode": 0, "data": {"messages": all_msgs[start : idx + 1]}}

        with patch.object(qq, "call_onebot", side_effect=fake_onebot):
            qq.sync_chat_history(self.conn, "private", 200001, need_count=3, page_size=3, delay_secs=0.0)
            qq.sync_chat_history(self.conn, "private", 200001, need_count=10, page_size=3, delay_secs=0.0)
            rows, _ = qq.query_cached_history(self.conn, "private", 200001, limit=10, order="asc")
            self.assertEqual([r["text_content"] for r in rows], [m["raw_message"] for m in all_msgs])

    def test_time_parsing_and_range_filters(self):
        now = int(time.time())
        t_2h = qq.parse_time_spec("2h")
        self.assertAlmostEqual(t_2h, now - 7200, delta=5)
        t_1d = qq.parse_time_spec("1d")
        self.assertAlmostEqual(t_1d, now - 86400, delta=5)
        t_today = qq.parse_time_spec("today")
        expected_today = int(dt.datetime.now().replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
        self.assertEqual(t_today, expected_today)
        self.assertEqual(qq.parse_time_spec("1795680465"), 1795680465)
        self.assertIsInstance(qq.parse_time_spec("2026-11-26 12:30"), int)

        msgs = [make_group_msg(i, 1700000000 + i * 100, f"t-{i}") for i in range(1, 11)]
        qq.upsert_messages(self.conn, "group", 9999, msgs)
        rows, _ = qq.query_cached_history(
            self.conn, "group", 9999, limit=10, since_ts=1700000300, until_ts=1700000700, order="asc"
        )
        self.assertEqual([r["message_seq"] for r in rows], [3, 4, 5, 6, 7])

        before_rows, _ = qq.query_cached_history(self.conn, "group", 9999, limit=2, before_id=100006, order="asc")
        self.assertEqual([r["message_seq"] for r in before_rows], [4, 5])

        after_rows, _ = qq.query_cached_history(self.conn, "group", 9999, limit=2, after_id=100005, order="asc")
        self.assertEqual([r["message_seq"] for r in after_rows], [6, 7])

    def test_search_fts5_short_word_regex_sender_context(self):
        msgs = [
            make_group_msg(1, 1700000001, "第一条上下文", sender_id=101, nickname="甲"),
            make_group_msg(2, 1700000002, "欢迎使用 madoka 机器人", sender_id=102, nickname="乙"),
            make_group_msg(3, 1700000003, "紧随其后的上下文", sender_id=101, nickname="甲"),
            make_group_msg(4, 1700000004, "群里测试单字检索", sender_id=103, nickname="丙"),
        ]
        qq.upsert_messages(self.conn, "group", 9999, msgs)

        # >= 3 chars -> FTS5 trigram
        hits_fts = qq.search_cached_messages(self.conn, "madoka")
        self.assertEqual(len(hits_fts), 1)
        self.assertEqual(hits_fts[0]["message_id"], 100002)

        # < 3 chars -> LIKE fallback
        hits_short = qq.search_cached_messages(self.conn, "群")
        self.assertEqual(len(hits_short), 1)
        self.assertEqual(hits_short[0]["message_id"], 100004)

        # regex + sender filter
        hits_re = qq.search_cached_messages(self.conn, r"mad\w+a", sender_id=102, regex=True)
        self.assertEqual(len(hits_re), 1)
        self.assertEqual(len(qq.search_cached_messages(self.conn, r"mad\w+a", sender_id=101, regex=True)), 0)

        # context=1 around msg 2
        ctx_rows = qq._fetch_context_around(self.conn, hits_fts[0], 1)
        self.assertEqual([r["message_id"] for r in ctx_rows], [100001, 100002, 100003])

    def test_render_dedup_reply_and_forward_cache(self):
        segs = [
            {"type": "markdown", "data": {"content": "告警通知"}},
            {"type": "text", "data": {"text": "告警通知"}},
        ]
        txt, has_media = qq.render_segments(segs)
        self.assertEqual(txt, "告警通知")
        self.assertFalse(has_media)

        # Reply expand from local cache
        qq.upsert_messages(self.conn, "group", 9999, [make_group_msg(1, 1700000001, "被引用原话", sender_id=222, nickname="Bob")])
        r_txt, _ = qq.render_segments(
            [{"type": "reply", "data": {"id": "100001"}}, {"type": "text", "data": {"text": "赞同"}}],
            conn=self.conn,
            expand_reply=True,
        )
        self.assertIn("Bob: 被引用原话", r_txt)
        self.assertIn("赞同", r_txt)

        # Forward expand + forward_cache hit on second call
        fwd_calls = []

        def fake_fwd(endpoint, payload):
            fwd_calls.append(endpoint)
            return {
                "status": "ok",
                "retcode": 0,
                "data": {
                    "messages": [
                        make_group_msg(99, 1700000050, "转发里的消息", sender_id=333, nickname="Carol")
                    ]
                },
            }

        with patch.object(qq, "call_onebot", side_effect=fake_fwd):
            f_txt1, _ = qq.render_segments(
                [{"type": "forward", "data": {"id": "res_abc"}}],
                conn=self.conn,
                expand_forward=True,
            )
            f_txt2, _ = qq.render_segments(
                [{"type": "forward", "data": {"id": "res_abc"}}],
                conn=self.conn,
                expand_forward=True,
            )
        self.assertEqual(len(fwd_calls), 1)
        self.assertIn("Carol: 转发里的消息", f_txt1)
        self.assertEqual(f_txt1, f_txt2)

    def test_build_segments_regression(self):
        g_segs = qq.build_segments("[at:200002]晚上好", allow_at=True)
        self.assertEqual(
            g_segs,
            [
                {"type": "at", "data": {"qq": "200002"}},
                {"type": "text", "data": {"text": " "}},
                {"type": "text", "data": {"text": "晚上好"}},
            ],
        )
        p_segs = qq.build_segments("[at:200002] 晚上好", allow_at=False)
        self.assertEqual(p_segs, [{"type": "text", "data": {"text": "晚上好"}}])

    def test_essence_filter_format_and_cmd(self):
        items = [
            {
                "msg_seq": 200,
                "sender_id": 1001,
                "sender_nick": "Alice",
                "sender_time": 1796000000,
                "operator_id": 2001,
                "operator_nick": "AdminA",
                "operator_time": 1796000100,
                "message_id": 50002,
                "content": [
                    {"type": "text", "data": {"text": "第二条精华\n换行测试"}},
                    {"type": "image", "data": {"file": "", "url": "https://example.com/a.png"}},
                ],
            },
            {
                "msg_seq": 100,
                "sender_id": 1002,
                "sender_nick": "Bob",
                "sender_time": 1701000000,
                "operator_id": 2002,
                "operator_nick": "AdminB",
                "operator_time": 1701000050,
                "message_id": 50001,
                "content": [{"type": "text", "data": {"text": "早期名场面"}}],
            },
        ]

        # Default desc order
        all_matched = qq.filter_essence_messages(items)
        self.assertEqual([it["message_id"] for it, _ in all_matched], [50002, 50001])

        # Asc order
        asc_matched = qq.filter_essence_messages(items, order="asc")
        self.assertEqual([it["message_id"] for it, _ in asc_matched], [50001, 50002])

        # Query + sender + operator + time filter
        self.assertEqual(len(qq.filter_essence_messages(items, query="名场面")), 1)
        self.assertEqual(len(qq.filter_essence_messages(items, query="admina")), 1)
        self.assertEqual(len(qq.filter_essence_messages(items, sender_id=1001)), 1)
        self.assertEqual(len(qq.filter_essence_messages(items, operator_id=2002)), 1)
        self.assertEqual(len(qq.filter_essence_messages(items, since_ts=1750000000)), 1)
        self.assertEqual(len(qq.filter_essence_messages(items, until_ts=1750000000)), 1)

        line = qq.format_essence_line(1, items[0])
        self.assertIn("Alice(1001) #50002", line)
        self.assertIn("加精:AdminA", line)
        self.assertIn("第二条精华 ↵ 换行测试[图片]", line)

    def test_resolve_emoji_like_id_and_cmd_react(self):
        # Verified QQ system / super / hidden faces by ID and Chinese name/alias
        self.assertEqual(qq.resolve_emoji_like_id("76"), ("76", "赞(#76)"))
        self.assertEqual(qq.resolve_emoji_like_id("387"), ("387", "太好笑(#387)"))
        self.assertEqual(qq.resolve_emoji_like_id("太好笑"), ("387", "太好笑(#387)"))
        self.assertEqual(qq.resolve_emoji_like_id("/不是吧"), ("476", "不是吧(#476)"))
        self.assertEqual(qq.resolve_emoji_like_id("打call"), ("311", "打call(#311)"))
        self.assertEqual(qq.resolve_emoji_like_id("续火"), ("424", "续标识(#424)"))
        self.assertEqual(qq.resolve_emoji_like_id("+1"), ("449", "+1(#449)"))
        self.assertEqual(qq.resolve_emoji_like_id("转圈圈"), ("538", "转圈圈(#538)"))
        self.assertEqual(qq.resolve_emoji_like_id("0"), ("0", "惊讶(#0)"))
        self.assertEqual(qq.resolve_emoji_like_id("微笑"), ("14", "微笑(#14)"))
        self.assertEqual(qq.resolve_emoji_like_id("超级微笑"), ("452", "微笑(#452)"))

        # Verified Unicode emojis
        self.assertEqual(qq.resolve_emoji_like_id("㊗️"), ("12951", "㊗(12951)"))
        self.assertEqual(qq.resolve_emoji_like_id("👍"), ("128077", "👍(128077)"))
        self.assertEqual(qq.resolve_emoji_like_id("12951"), ("12951", "㊗(12951)"))
        self.assertEqual(qq.resolve_emoji_like_id("✨"), ("10024", "✨(10024)"))

        # Semantic synonym downgrades for modern / QQ-unrenderable emojis
        r_rofl = qq.qq_reactions.resolve_reaction("🤣")
        self.assertEqual(r_rofl.emoji_id, "387")
        self.assertEqual(r_rofl.fallback_from, "🤣")
        self.assertEqual(qq.resolve_emoji_like_id("129315"), ("387", "太好笑(#387)"))
        self.assertEqual(qq.resolve_emoji_like_id("❤️"), ("66", "爱心(#66)"))
        self.assertEqual(qq.resolve_emoji_like_id("10084"), ("66", "爱心(#66)"))
        self.assertEqual(qq.resolve_emoji_like_id("🫶"), ("319", "比心(#319)"))
        self.assertEqual(qq.resolve_emoji_like_id("🤯"), ("357", "裂开(#357)"))
        self.assertEqual(qq.resolve_emoji_like_id("🫡"), ("282", "敬礼(#282)"))
        self.assertEqual(qq.resolve_emoji_like_id("🤝"), ("78", "握手(#78)"))
        self.assertEqual(qq.resolve_emoji_like_id("💀"), ("37", "骷髅(#37)"))
        self.assertEqual(qq.resolve_emoji_like_id("🤷‍♂️"), ("174", "无奈(#174)"))
        self.assertEqual(qq.resolve_emoji_like_id("🥂"), ("127867", "🍻(127867)"))

        # Unsupported emojis without a true synonym and malformed inputs must be rejected
        for bad in ("", "-5", "abc", "👍🏻", "👍👍", "🤡", "129313", "🪵", "🥑", "999999"):
            with self.assertRaises(ValueError):
                qq.resolve_emoji_like_id(bad)

        # Raw numeric fallback is allowed only for --unset cleanup
        self.assertEqual(qq.resolve_emoji_like_id("129313", allow_raw_numeric=True), ("129313", "🤡(129313)"))

        calls = []

        def fake_onebot(endpoint, payload):
            calls.append((endpoint, dict(payload)))
            return {"status": "ok", "retcode": 0, "data": None}

        parser = qq.build_parser()
        args_add = parser.parse_args(["react", "--", "-100000030", "㊗️"])
        args_fb = parser.parse_args(["react", "--", "-100000030", "🤣"])
        args_del = parser.parse_args(["react", "--unset", "--", "-100000030", "76"])
        with patch.object(qq, "call_onebot", side_effect=fake_onebot):
            qq.cmd_react(args_add)
            qq.cmd_react(args_fb)
            qq.cmd_react(args_del)

        self.assertEqual(
            calls,
            [
                ("/set_msg_emoji_like", {"message_id": -100000030, "emoji_id": "12951", "set": True}),
                ("/set_msg_emoji_like", {"message_id": -100000030, "emoji_id": "387", "set": True}),
                ("/set_msg_emoji_like", {"message_id": -100000030, "emoji_id": "76", "set": False}),
            ],
        )

        # Non-ok OneBot response must raise OneBotApiError instead of claiming success
        def fake_fail(endpoint, payload):
            return {"status": "failed", "retcode": 100, "wording": "not supported on private messages"}

        with patch.object(qq, "call_onebot", side_effect=fake_fail):
            with self.assertRaises(qq.OneBotApiError):
                qq.cmd_react(args_add)

        # --list catalog output (filtered text & json)
        buf = io.StringIO()
        args_list = parser.parse_args(["react", "--list", "-q", "太好笑"])
        with redirect_stdout(buf):
            qq.cmd_react(args_list)
        self.assertIn("387", buf.getvalue())
        self.assertIn("滚动笑哭", buf.getvalue())

        buf_json = io.StringIO()
        args_list_json = parser.parse_args(["react", "--list", "--pack", "fallback", "--json"])
        with redirect_stdout(buf_json):
            qq.cmd_react(args_list_json)
        parsed = json.loads(buf_json.getvalue())
        self.assertGreaterEqual(parsed["counts"]["fallbacks"], 40)
        self.assertTrue(any(x["source"] == "🤣" and x["target_id"] == "387" for x in parsed["fallbacks"]))

    def test_collect_downloadable_segments_respects_depth_3_and_inline_nodes(self):
        # Level 1 -> Level 2 (inline node) -> Level 3 -> Level 4 (must be skipped at max_depth=3)
        fwd_map = {
            "f1": [
                {"message": [{"type": "video", "data": {"file": "v1.mp4", "url": "https://example.com/v1.mp4"}}]},
                {
                    "message": [
                        {
                            "type": "forward",
                            "data": {
                                "content": [
                                    {
                                        "type": "node",
                                        "data": {
                                            "content": [
                                                {"type": "video", "data": {"file": "v2.mp4", "url": "https://example.com/v2.mp4"}},
                                                {"type": "forward", "data": {"id": "f3"}},
                                            ]
                                        },
                                    }
                                ]
                            },
                        }
                    ]
                },
            ],
            "f3": [
                {"message": [{"type": "video", "data": {"file": "v3.mp4", "url": "https://example.com/v3.mp4"}}]},
                {"message": [{"type": "forward", "data": {"id": "f4"}}]},
            ],
            "f4": [
                {"message": [{"type": "video", "data": {"file": "v4_too_deep.mp4", "url": "https://example.com/v4.mp4"}}]},
            ],
        }

        def fake_fetch(fid, conn=None, use_cache=True):
            return fwd_map.get(fid, [])

        outer = [{"type": "forward", "data": {"id": "f1"}}]
        with patch.object(qq, "fetch_forward_nodes", side_effect=fake_fetch):
            segs = qq._collect_downloadable_segments(outer, conn=self.conn, max_depth=3)

        files = [s["data"]["file"] for s in segs]
        self.assertEqual(files, ["v1.mp4", "v2.mp4", "v3.mp4"])

    def test_cmd_download_slices_video_and_deletes_raw_file(self):
        import io
        import json

        out_dir = os.path.join(self.tmpdir.name, "dl")
        os.makedirs(out_dir, exist_ok=True)

        msg_data = {
            "message": [
                {"type": "video", "data": {"file": "ok.mp4", "url": "https://example.com/ok.mp4"}},
                {"type": "video", "data": {"file": "bad.mp4", "url": "https://example.com/bad.mp4"}},
                {"type": "file", "data": {"file": "ignored.zip", "url": "https://example.com/ignored.zip"}},
            ]
        }

        def fake_api_post(endpoint, payload):
            if endpoint == "/get_msg":
                return {"status": "ok", "retcode": 0, "data": msg_data}
            raise AssertionError(f"unexpected endpoint {endpoint}")

        def fake_stream(opener, req, dest, timeout=60.0, max_bytes=0):
            with open(dest, "wb") as fw:
                fw.write(b"fake-mp4-bytes")
            return 14

        def fake_slice(video_path, max_frames=9):
            if "bad.mp4" in video_path:
                return None
            grid = os.path.join(os.path.dirname(video_path), "0_ok_video_frames.png")
            with open(grid, "wb") as fw:
                fw.write(b"\x89PNG\r\n\x1a\nfake")
            return {
                "ok": True,
                "duration_secs": 10.4,
                "width": 720,
                "height": 1280,
                "sampled_frames": 9,
                "grid_path": grid,
            }

        parser = qq.build_parser()
        args = parser.parse_args(
            [
                "download",
                "--out",
                out_dir,
                "--depth",
                "3",
                "--visual-only",
                "--delete-raw-video",
                "--max-videos",
                "2",
                "--json",
                "12345",
            ]
        )
        buf = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "get_cache_db_path", return_value=self.db_path), \
             patch.object(qq, "_stream_download_with_limit", side_effect=fake_stream), \
             patch.object(qq, "_maybe_extract_video_frames", side_effect=fake_slice), \
             patch("sys.stdout", buf):
            qq.cmd_download(args)

        items = json.loads(buf.getvalue())
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]["type"], "video")
        self.assertTrue(items[0]["video_sliced"])
        self.assertTrue(items[0]["raw_deleted"])
        self.assertTrue(items[0]["frames_path"].endswith("_video_frames.png"))
        self.assertTrue(os.path.isfile(items[0]["frames_path"]))
        # Raw mp4 files must be deleted (both succeeded and failed)
        self.assertFalse(os.path.exists(os.path.join(out_dir, "0_ok.mp4")))
        self.assertFalse(os.path.exists(os.path.join(out_dir, "1_bad.mp4")))
        self.assertFalse(os.path.exists(os.path.join(out_dir, "2_ignored.zip")))

    def test_cmd_download_extracts_sandboxed_video_audio_with_cap(self):
        import io
        import json
        out_dir = os.path.join(self.tmpdir.name, "dl_video_audio_out")

        def fake_api_post(endpoint, payload):
            self.assertEqual(endpoint, "/get_msg")
            return {
                "status": "ok",
                "retcode": 0,
                "data": {
                    "message": [
                        {"type": "video", "data": {"file": "clip1.mp4", "url": "https://example.com/clip1.mp4"}},
                        {"type": "video", "data": {"file": "clip2.mp4", "url": "https://example.com/clip2.mp4"}},
                    ]
                },
            }

        def fake_stream(_opener, _req, dest, timeout=60.0, max_bytes=0):
            with open(dest, "wb") as f:
                f.write(b"\x00\x00\x00\x18ftypmp42fakevideo")
            return 24

        def fake_slice(video_path, max_frames=9, audio_out=None, max_audio_secs=600, max_audio_bytes=20971520):
            grid = os.path.join(os.path.dirname(video_path), f"{os.path.splitext(os.path.basename(video_path))[0]}_video_frames.png")
            with open(grid, "wb") as f:
                f.write(b"\x89PNG\r\n\x1a\nFAKEPNG")
            res = {
                "ok": True,
                "duration_secs": 16.2,
                "width": 720,
                "height": 1280,
                "sampled_frames": 9,
                "timestamps": [0.5, 8.0, 15.5],
                "grid_path": grid,
                "has_audio": True,
                "audio_path": None,
                "audio_duration_secs": None,
                "audio_bytes": None,
                "audio_skipped_reason": None,
            }
            if audio_out:
                with open(audio_out, "wb") as f:
                    f.write(b"\x00\x00\x00\x14ftypM4A \x00\x00\x00\x00M4A ")
                res["audio_path"] = audio_out
                res["audio_duration_secs"] = 16.2
                res["audio_bytes"] = 20
            return res

        class FakeSandbox:
            def inspect_and_extract(self, raw_path, target_dir, display_name, max_bytes=0, delete_raw=True):
                final_path = os.path.join(target_dir, display_name)
                with open(raw_path, "rb") as src, open(final_path, "wb") as dst:
                    data = src.read()
                    dst.write(data)
                if delete_raw and os.path.exists(raw_path):
                    os.unlink(raw_path)
                return {
                    "ok": True,
                    "kind": "audio",
                    "format": "m4a",
                    "duration_secs": 16.2,
                    "path": final_path,
                    "bytes": len(data),
                }

        parser = qq.build_parser()
        args = parser.parse_args(
            [
                "download",
                "--out",
                out_dir,
                "--visual-only",
                "--delete-raw-video",
                "--extract-video-audio",
                "--max-videos",
                "2",
                "--max-audios",
                "1",
                "--json",
                "54321",
            ]
        )
        buf = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "get_cache_db_path", return_value=self.db_path), \
             patch.object(qq, "_stream_download_with_limit", side_effect=fake_stream), \
             patch.object(qq, "_maybe_extract_video_frames", side_effect=fake_slice), \
             patch.object(qq, "_load_doc_sandbox", return_value=FakeSandbox()), \
             patch("sys.stdout", buf):
            qq.cmd_download(args)

        items = json.loads(buf.getvalue())
        self.assertEqual(len(items), 2)
        self.assertTrue(items[0]["video_sliced"])
        self.assertTrue(items[0]["audio_sandboxed"])
        self.assertTrue(items[0]["audio_path"].endswith("_video_audio.m4a"))
        self.assertTrue(os.path.isfile(items[0]["audio_path"]))
        self.assertEqual(items[0]["audio_format"], "m4a")
        # Second video exceeds --max-audios 1, so frames exist but no audio extracted
        self.assertTrue(items[1]["video_sliced"])
        self.assertNotIn("audio_path", items[1])
        self.assertFalse(os.path.exists(os.path.join(out_dir, "0_clip1.mp4")))
        self.assertFalse(os.path.exists(os.path.join(out_dir, "1_clip2.mp4")))

    def test_group_files_search_and_sandbox_get_enforces_limits(self):
        import io
        import json
        out_dir = os.path.join(self.tmpdir.name, "gfile_out")

        def fake_api_post(endpoint, payload):
            if endpoint == "/get_group_root_files":
                return {
                    "status": "ok",
                    "retcode": 0,
                    "data": {
                        "folders": [
                            {
                                "folder_id": "/hist-1",
                                "folder_name": "社团资料",
                                "total_file_count": 1,
                            }
                        ],
                        "files": [
                            {
                                "group_id": 100001,
                                "file_id": "/big-1",
                                "busid": 102,
                                "file_name": "huge.pdf",
                                "file_size": 25 * 1024 * 1024,
                                "upload_time": 1700000000,
                                "modify_time": 1700000000,
                                "uploader": 1001,
                                "uploader_name": "Tester",
                            },
                            {
                                "group_id": 100001,
                                "file_id": "/exe-1",
                                "busid": 102,
                                "file_name": "tool.exe",
                                "file_size": 1024,
                                "upload_time": 1700000000,
                                "modify_time": 1700000000,
                                "uploader": 1001,
                                "uploader_name": "Tester",
                            },
                        ],
                    },
                }
            if endpoint == "/get_group_files_by_folder" and payload.get("folder_id") == "/hist-1":
                return {
                    "status": "ok",
                    "retcode": 0,
                    "data": {
                        "folders": [],
                        "files": [
                            {
                                "group_id": 100001,
                                "file_id": "/doc-1",
                                "busid": 102,
                                "file_name": "大事记.txt",
                                "file_size": 128,
                                "upload_time": 1700000100,
                                "modify_time": 1700000100,
                                "uploader": 1002,
                                "uploader_name": "萌主",
                            }
                        ],
                    },
                }
            if endpoint == "/get_group_file_url" and payload.get("file_id") == "/doc-1":
                return {
                    "status": "ok",
                    "retcode": 0,
                    "data": {"url": "https://njc-download.ftn.qq.com/ftn_handler/abc?fname=doc"},
                }
            raise AssertionError(f"unexpected api_post: {endpoint} {payload}")

        parser = qq.build_parser()
        # 1. Search finds nested file in subfolder
        args_list = parser.parse_args(["files", "100001", "-q", "大事记", "--json"])
        buf = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), patch("sys.stdout", buf):
            qq.cmd_files(args_list)
        listed = json.loads(buf.getvalue())
        self.assertEqual(listed["total_matched"], 1)
        self.assertEqual(listed["files"][0]["display_path"], "社团资料/大事记.txt")
        self.assertTrue(listed["files"][0]["supported"])
        self.assertTrue(listed["files"][0]["within_limit"])

        # 2. >20MB file rejected before downloading
        args_big = parser.parse_args(["file-get", "100001", "/big-1", "--out", out_dir, "--sandbox"])
        with patch.object(qq, "api_post", side_effect=fake_api_post):
            with self.assertRaises(ValueError) as ctx:
                qq.cmd_file_get(args_big)
            self.assertIn("超过上限", str(ctx.exception))

        # 3. Unsupported .exe rejected before downloading
        args_exe = parser.parse_args(["file-get", "100001", "/exe-1", "--out", out_dir, "--sandbox"])
        with patch.object(qq, "api_post", side_effect=fake_api_post):
            with self.assertRaises(ValueError) as ctx:
                qq.cmd_file_get(args_exe)
            self.assertIn("白名单", str(ctx.exception))

        # 4. Valid file passes through doc_sandbox
        def fake_stream(opener, req, dest, timeout=60.0, max_bytes=0):
            with open(dest, "wb") as fw:
                fw.write("测试正文".encode("utf-8"))
            return 12

        class FakeSandbox:
            @staticmethod
            def classify_extension(name):
                if name.endswith(".txt"):
                    return True, ".txt", "text"
                if name.endswith(".pdf"):
                    return True, ".pdf", "pdf"
                return False, ".exe", "unsupported"

            @staticmethod
            def sanitize_stem(name, fallback="document"):
                return "大事记"

            @staticmethod
            def inspect_and_extract(raw_path, out_d, fname, **kwargs):
                os.unlink(raw_path)
                txt_p = os.path.join(out_d, "大事记.extracted.txt")
                with open(txt_p, "w", encoding="utf-8") as fw:
                    fw.write("测试正文\n")
                return {"ok": True, "kind": "text", "text_path": txt_p, "chars": 4}

        args_ok = parser.parse_args(["file-get", "100001", "/doc-1", "--out", out_dir, "--sandbox", "--json"])
        buf_ok = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "_stream_download_with_limit", side_effect=fake_stream), \
             patch.object(qq, "_load_doc_sandbox", return_value=FakeSandbox), \
             patch("sys.stdout", buf_ok):
            qq.cmd_file_get(args_ok)
        got = json.loads(buf_ok.getvalue())
        self.assertTrue(got["ok"])
        self.assertEqual(got["display_path"], "社团资料/大事记.txt")
        self.assertTrue(os.path.isfile(got["text_path"]))

    def test_cmd_download_sandbox_files_extracts_docs_and_filters_unsafe(self):
        import io
        import json
        parser = qq.build_parser()
        out_dir = os.path.join(self.tmpdir.name, "dl-sandbox")

        def fake_api_post(endpoint, payload=None):
            if endpoint == "/get_msg":
                return {
                    "data": {
                        "message_id": 777001,
                        "message": [
                            {
                                "type": "file",
                                "data": {
                                    "name": "evil.exe",
                                    "file_size": 1024,
                                    "url": "https://example.com/evil.exe",
                                },
                            },
                            {
                                "type": "file",
                                "data": {
                                    "name": "huge.pdf",
                                    "file_size": 30 * 1024 * 1024,
                                    "url": "https://example.com/huge.pdf",
                                },
                            },
                            {
                                "type": "file",
                                "data": {
                                    "name": "draft.docx",
                                    "file_size": 2048,
                                    "url": "https://example.com/draft.docx",
                                },
                            },
                        ],
                    }
                }
            raise AssertionError(f"unexpected endpoint: {endpoint}")

        def fake_stream(opener, req, dest, timeout=60.0, max_bytes=0):
            with open(dest, "wb") as fw:
                fw.write(b"fake docx bytes")
            return 15

        class FakeSandbox:
            @staticmethod
            def classify_extension(name):
                if name.endswith(".docx"):
                    return True, ".docx", "office"
                if name.endswith(".pdf"):
                    return True, ".pdf", "pdf"
                return False, ".exe", "unsupported"

            @staticmethod
            def sanitize_stem(name, fallback="document"):
                return "draft"

            @staticmethod
            def inspect_and_extract(raw_path, out_d, fname, **kwargs):
                os.unlink(raw_path)
                txt_p = os.path.join(out_d, "draft.extracted.txt")
                with open(txt_p, "w", encoding="utf-8") as fw:
                    fw.write("paper content\n")
                return {
                    "ok": True,
                    "kind": "docx",
                    "text_path": txt_p,
                    "pdf_path": None,
                    "chars": 13,
                    "warnings": [],
                }

        args = parser.parse_args(
            [
                "download",
                "--out",
                out_dir,
                "--visual-only",
                "--sandbox-files",
                "--max-docs",
                "5",
                "--json",
                "777001",
            ]
        )
        buf = io.StringIO()
        err = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "_stream_download_with_limit", side_effect=fake_stream), \
             patch.object(qq, "_load_doc_sandbox", return_value=FakeSandbox), \
             patch("sys.stdout", buf), \
             patch("sys.stderr", err):
            qq.cmd_download(args)

        got = json.loads(buf.getvalue())
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["type"], "file")
        self.assertTrue(got[0]["sandboxed"])
        self.assertEqual(got[0]["file_name"], "draft.docx")
        self.assertTrue(os.path.isfile(got[0]["text_path"]))
        self.assertIn("evil.exe", err.getvalue())
        self.assertIn("huge.pdf", err.getvalue())

    def test_cmd_download_sandbox_audio_and_max_audios_cap(self):
        import io
        import json
        parser = qq.build_parser()
        out_dir = os.path.join(self.tmpdir.name, "dl-audio")

        def fake_api_post(endpoint, payload=None):
            if endpoint == "/get_msg":
                return {
                    "data": {
                        "message_id": 777002,
                        "message": [
                            {
                                "type": "file",
                                "data": {
                                    "name": "track1.mp3",
                                    "file_size": 4096,
                                    "url": "https://example.com/track1.mp3",
                                },
                            },
                            {
                                "type": "file",
                                "data": {
                                    "name": "track2.m4a",
                                    "file_size": 4096,
                                    "url": "https://example.com/track2.m4a",
                                },
                            },
                        ],
                    }
                }
            raise AssertionError(f"unexpected endpoint: {endpoint}")

        def fake_stream(opener, req, dest, timeout=60.0, max_bytes=0):
            with open(dest, "wb") as fw:
                fw.write(b"ID3\x03\x00\x00\x00\x00\x00\x00fake")
            return 14

        class FakeAudioSandbox:
            @staticmethod
            def classify_extension(name):
                if name.endswith(".mp3"):
                    return True, ".mp3", "audio"
                if name.endswith(".m4a"):
                    return True, ".m4a", "audio"
                return False, "", "unsupported"

            @staticmethod
            def sanitize_stem(name, fallback="document"):
                return os.path.splitext(name)[0]

            @staticmethod
            def inspect_and_extract(raw_path, out_d, fname, **kwargs):
                os.unlink(raw_path)
                ext = os.path.splitext(fname)[1].lower()
                audio_p = os.path.join(out_d, os.path.basename(fname))
                with open(audio_p, "wb") as fw:
                    fw.write(b"validated audio")
                return {
                    "ok": True,
                    "kind": "audio",
                    "format": ext.lstrip("."),
                    "duration_secs": 236.4,
                    "path": audio_p,
                    "bytes": 15,
                    "warnings": [],
                }

        args = parser.parse_args(
            [
                "download",
                "--out",
                out_dir,
                "--visual-only",
                "--sandbox-files",
                "--max-docs",
                "5",
                "--max-audios",
                "1",
                "--json",
                "777002",
            ]
        )
        buf = io.StringIO()
        err = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "_stream_download_with_limit", side_effect=fake_stream), \
             patch.object(qq, "_load_doc_sandbox", return_value=FakeAudioSandbox), \
             patch("sys.stdout", buf), \
             patch("sys.stderr", err):
            qq.cmd_download(args)

        got = json.loads(buf.getvalue())
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["type"], "file_audio")
        self.assertTrue(got[0]["sandboxed"])
        self.assertEqual(got[0]["file_name"], "track1.mp3")
        self.assertEqual(got[0]["format"], "mp3")
        self.assertEqual(got[0]["duration_secs"], 236.4)
        self.assertTrue(os.path.isfile(got[0]["path"]))
        self.assertIn("track2.m4a", err.getvalue())

    def test_cmd_download_record_dual_track_success(self):
        import base64
        import io
        import json

        parser = qq.build_parser()
        out_dir = os.path.join(self.tmpdir.name, "dl-record-dual")

        def fake_api_post(endpoint, payload=None):
            if endpoint == "/get_msg":
                return {
                    "data": {
                        "message_id": 777010,
                        "message": [
                            {
                                "type": "record",
                                "data": {
                                    "file": "sample_voice.amr",
                                },
                            }
                        ],
                    }
                }
            raise AssertionError(f"unexpected endpoint: {endpoint}")

        def fake_soft_post(endpoint, payload=None, timeout=15.0):
            if endpoint == "/get_record":
                self.assertEqual(payload.get("out_format"), "mp3")
                self.assertEqual(payload.get("file"), "sample_voice.amr")
                return {
                    "status": "ok",
                    "retcode": 0,
                    "data": {
                        "out_format": "mp3",
                        "base64": base64.b64encode(b"ID3\x04\x00\x00\x00\x00\x00\x00fake-mp3").decode("ascii"),
                    },
                }
            if endpoint == "/fetch_ptt_text":
                self.assertEqual(payload.get("message_id"), 777010)
                return {
                    "status": "ok",
                    "retcode": 0,
                    "data": {"text": "今天晚上一起吃拉面吧"},
                }
            raise AssertionError(f"unexpected soft endpoint: {endpoint}")

        class FakeVoiceSandbox:
            @staticmethod
            def inspect_and_extract(raw_path, out_d, fname, **kwargs):
                os.unlink(raw_path)
                audio_p = os.path.join(out_d, os.path.basename(fname))
                with open(audio_p, "wb") as fw:
                    fw.write(b"validated-voice-mp3")
                return {
                    "ok": True,
                    "kind": "audio",
                    "format": "mp3",
                    "duration_secs": 4.6,
                    "path": audio_p,
                    "bytes": 19,
                    "warnings": [],
                }

        args = parser.parse_args(
            [
                "download",
                "--out",
                out_dir,
                "--visual-only",
                "--sandbox-files",
                "--include-records",
                "--max-audios",
                "2",
                "--json",
                "777010",
            ]
        )
        buf = io.StringIO()
        err = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "_api_post_soft", side_effect=fake_soft_post), \
             patch.object(qq, "_load_doc_sandbox", return_value=FakeVoiceSandbox), \
             patch("sys.stdout", buf), \
             patch("sys.stderr", err):
            qq.cmd_download(args)

        got = json.loads(buf.getvalue())
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["type"], "record_audio")
        self.assertTrue(got[0]["sandboxed"])
        self.assertEqual(got[0]["format"], "mp3")
        self.assertEqual(got[0]["duration_secs"], 4.6)
        self.assertEqual(got[0]["transcript"], "今天晚上一起吃拉面吧")
        self.assertTrue(os.path.isfile(got[0]["path"]))

    def test_cmd_download_record_falls_back_to_ptt_text_when_audio_fails(self):
        import io
        import json

        parser = qq.build_parser()
        out_dir = os.path.join(self.tmpdir.name, "dl-record-fallback")

        def fake_api_post(endpoint, payload=None):
            if endpoint == "/get_msg":
                return {
                    "data": {
                        "message_id": 777011,
                        "message": [
                            {"type": "record", "data": {"file": "broken.amr"}},
                        ],
                    }
                }
            raise AssertionError(f"unexpected endpoint: {endpoint}")

        def fake_soft_post(endpoint, payload=None, timeout=15.0):
            if endpoint == "/get_record":
                raise qq.OneBotApiError("ffmpeg failed")
            if endpoint == "/fetch_ptt_text":
                return {"status": "ok", "retcode": 0, "data": {"text": "兜底转文字成功"}}
            raise AssertionError(f"unexpected soft endpoint: {endpoint}")

        args = parser.parse_args(
            ["download", "--out", out_dir, "--visual-only", "--include-records", "--json", "777011"]
        )
        buf = io.StringIO()
        err = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "_api_post_soft", side_effect=fake_soft_post), \
             patch("sys.stdout", buf), \
             patch("sys.stderr", err):
            qq.cmd_download(args)

        got = json.loads(buf.getvalue())
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["type"], "record_text")
        self.assertIsNone(got[0]["path"])
        self.assertEqual(got[0]["transcript"], "兜底转文字成功")

    def test_cmd_download_record_native_only_skips_ptt_text(self):
        import base64
        import io
        import json

        parser = qq.build_parser()
        out_dir = os.path.join(self.tmpdir.name, "dl-record-native-only")
        called_endpoints = []

        def fake_api_post(endpoint, payload=None):
            if endpoint == "/get_msg":
                return {
                    "data": {
                        "message_id": 777012,
                        "message": [
                            {"type": "record", "data": {"file": "fast_voice.amr"}},
                        ],
                    }
                }
            raise AssertionError(f"unexpected endpoint: {endpoint}")

        def fake_soft_post(endpoint, payload=None, timeout=15.0):
            called_endpoints.append(endpoint)
            if endpoint == "/get_record":
                return {
                    "status": "ok",
                    "retcode": 0,
                    "data": {"base64": base64.b64encode(b"ID3\x03\x00native-only-mp3").decode("ascii")},
                }
            raise AssertionError(f"native_only must not call {endpoint}")

        class FakeVoiceSandbox:
            @staticmethod
            def inspect_and_extract(raw_path, dest_dir, file_name, max_bytes=0, delete_raw=True):
                if delete_raw and os.path.exists(raw_path):
                    os.unlink(raw_path)
                audio_p = os.path.join(dest_dir, file_name)
                with open(audio_p, "wb") as fw:
                    fw.write(b"ID3\x03\x00native-only-mp3")
                return {
                    "ok": True,
                    "kind": "audio",
                    "format": "mp3",
                    "duration_secs": 3.2,
                    "path": audio_p,
                    "bytes": 19,
                    "warnings": [],
                }

        args = parser.parse_args(
            [
                "download",
                "--out",
                out_dir,
                "--visual-only",
                "--sandbox-files",
                "--include-records",
                "--record-mode",
                "native_only",
                "--max-audios",
                "2",
                "--json",
                "777012",
            ]
        )
        buf = io.StringIO()
        err = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "_api_post_soft", side_effect=fake_soft_post), \
             patch.object(qq, "_load_doc_sandbox", return_value=FakeVoiceSandbox), \
             patch("sys.stdout", buf), \
             patch("sys.stderr", err):
            qq.cmd_download(args)

        got = json.loads(buf.getvalue())
        self.assertEqual(called_endpoints, ["/get_record"])
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["type"], "record_audio")
        self.assertNotIn("transcript", got[0])
        self.assertTrue(os.path.isfile(got[0]["path"]))

    def test_cmd_download_record_text_only_skips_get_record(self):
        import io
        import json

        parser = qq.build_parser()
        out_dir = os.path.join(self.tmpdir.name, "dl-record-text-only")
        called_endpoints = []

        def fake_api_post(endpoint, payload=None):
            if endpoint == "/get_msg":
                return {
                    "data": {
                        "message_id": 777013,
                        "message": [
                            {"type": "record", "data": {"file": "text_only.amr"}},
                        ],
                    }
                }
            raise AssertionError(f"unexpected endpoint: {endpoint}")

        def fake_soft_post(endpoint, payload=None, timeout=15.0):
            called_endpoints.append(endpoint)
            if endpoint == "/fetch_ptt_text":
                return {"status": "ok", "retcode": 0, "data": {"text": "只要转文字"}}
            raise AssertionError(f"text_only must not call {endpoint}")

        args = parser.parse_args(
            [
                "download",
                "--out",
                out_dir,
                "--visual-only",
                "--include-records",
                "--record-mode",
                "text_only",
                "--json",
                "777013",
            ]
        )
        buf = io.StringIO()
        err = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "_api_post_soft", side_effect=fake_soft_post), \
             patch("sys.stdout", buf), \
             patch("sys.stderr", err):
            qq.cmd_download(args)

        got = json.loads(buf.getvalue())
        self.assertEqual(called_endpoints, ["/fetch_ptt_text"])
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["type"], "record_text")
        self.assertEqual(got[0]["transcript"], "只要转文字")

    def test_cmd_download_record_keeps_audio_when_ptt_text_fails(self):
        import base64
        import io
        import json

        parser = qq.build_parser()
        out_dir = os.path.join(self.tmpdir.name, "dl-record-audio-only")

        def fake_api_post(endpoint, payload=None):
            if endpoint == "/get_msg":
                return {
                    "data": {
                        "message_id": 777012,
                        "message": [
                            {"type": "record", "data": {"file": "sing.amr"}},
                        ],
                    }
                }
            raise AssertionError(f"unexpected endpoint: {endpoint}")

        def fake_soft_post(endpoint, payload=None, timeout=15.0):
            if endpoint == "/get_record":
                return {
                    "status": "ok",
                    "retcode": 0,
                    "data": {
                        "out_format": "mp3",
                        "base64": base64.b64encode(b"ID3\x04\x00\x00\x00\x00\x00\x00song").decode("ascii"),
                    },
                }
            if endpoint == "/fetch_ptt_text":
                raise qq.OneBotApiError("ptt timeout")
            raise AssertionError(f"unexpected soft endpoint: {endpoint}")

        class FakeVoiceSandbox:
            @staticmethod
            def inspect_and_extract(raw_path, out_d, fname, **kwargs):
                os.unlink(raw_path)
                audio_p = os.path.join(out_d, os.path.basename(fname))
                with open(audio_p, "wb") as fw:
                    fw.write(b"validated-song")
                return {
                    "ok": True,
                    "kind": "audio",
                    "format": "mp3",
                    "duration_secs": 8.2,
                    "path": audio_p,
                    "bytes": 14,
                    "warnings": [],
                }

        args = parser.parse_args(
            ["download", "--out", out_dir, "--visual-only", "--include-records", "--json", "777012"]
        )
        buf = io.StringIO()
        err = io.StringIO()
        with patch.object(qq, "api_post", side_effect=fake_api_post), \
             patch.object(qq, "_api_post_soft", side_effect=fake_soft_post), \
             patch.object(qq, "_load_doc_sandbox", return_value=FakeVoiceSandbox), \
             patch("sys.stdout", buf), \
             patch("sys.stderr", err):
            qq.cmd_download(args)

        got = json.loads(buf.getvalue())
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0]["type"], "record_audio")
        self.assertNotIn("transcript", got[0])
        self.assertEqual(got[0]["duration_secs"], 8.2)
        self.assertTrue(os.path.isfile(got[0]["path"]))

    def test_cmd_avatar_user_group_and_invalid_magic(self):
        import io
        import json

        self.assertEqual(
            qq.build_avatar_url("user", 100001, 640),
            "https://q1.qlogo.cn/g?b=qq&nk=100001&s=640",
        )
        self.assertEqual(
            qq.build_avatar_url("group", 200002, 140),
            "https://p.qlogo.cn/gh/200002/200002/140",
        )
        with self.assertRaises(ValueError):
            qq.build_avatar_url("user", 0, 640)

        parser = qq.build_parser()
        out_dir = os.path.join(self.tmpdir.name, "avatars")

        def fake_png_stream(opener, req, dest, timeout=20.0, max_bytes=0):
            payload = b"\x89PNG\r\n\x1a\n" + b"\x00" * 32
            with open(dest, "wb") as fw:
                fw.write(payload)
            return len(payload)

        args_u = parser.parse_args(["avatar", "100001", "--out", out_dir, "--json"])
        buf = io.StringIO()
        with patch.object(qq, "_stream_download_with_limit", side_effect=fake_png_stream), \
             patch("sys.stdout", buf):
            qq.cmd_avatar(args_u)
        got_u = json.loads(buf.getvalue())
        self.assertEqual(got_u["kind"], "user")
        self.assertEqual(got_u["id"], 100001)
        self.assertEqual(got_u["mime"], "image/png")
        self.assertTrue(got_u["path"].endswith("user_100001.png"))
        self.assertTrue(os.path.isfile(got_u["path"]))

        args_g = parser.parse_args(["avatar", "--group", "200002", "--size", "140", "--out", out_dir, "--json"])
        buf_g = io.StringIO()
        with patch.object(qq, "_stream_download_with_limit", side_effect=fake_png_stream), \
             patch("sys.stdout", buf_g):
            qq.cmd_avatar(args_g)
        got_g = json.loads(buf_g.getvalue())
        self.assertEqual(got_g["kind"], "group")
        self.assertEqual(got_g["id"], 200002)
        self.assertTrue(got_g["path"].endswith("group_200002.png"))

        def fake_bad_stream(opener, req, dest, timeout=20.0, max_bytes=0):
            with open(dest, "wb") as fw:
                fw.write(b"<html>not an image</html>")
            return 25

        args_bad = parser.parse_args(["avatar", "100001", "--out", out_dir])
        with patch.object(qq, "_stream_download_with_limit", side_effect=fake_bad_stream):
            with self.assertRaises(qq.OneBotApiError):
                qq.cmd_avatar(args_bad)

        args_both = parser.parse_args(["avatar", "100001", "--group", "200002"])
        with self.assertRaises(ValueError):
            qq.cmd_avatar(args_both)

    def test_record_gray_tip_notice_and_pagination_safety(self):
        import io
        import json

        # Seed normal messages first so cached sender labels and sync_state exist.
        seed_msgs = [
            make_group_msg(1, 1700000100, "早安", sender_id=100001, nickname="Alice"),
            make_group_msg(2, 1700000105, "猜猜我的拍一拍", sender_id=100002, nickname="Bob"),
        ]
        qq.upsert_messages(self.conn, "group", 9999, seed_msgs)

        # 1) Group poke with raw_info (SnowLuma / NapCat style)
        poke_event = {
            "post_type": "notice",
            "notice_type": "notify",
            "sub_type": "poke",
            "time": 1700000110,
            "self_id": 100001,
            "group_id": 9999,
            "user_id": 100001,
            "target_id": 100002,
            "raw_info": [
                {"type": "qq", "uid": "100001"},
                {"type": "nor", "txt": "拍了拍"},
                {"type": "qq", "uid": "100002"},
                {"type": "nor", "txt": "的ZOOT，-18w"},
            ],
        }
        res1 = qq.record_gray_tip_notice(self.conn, poke_event)
        self.assertIsNotNone(res1)
        self.assertEqual(res1["chat_type"], "group")
        self.assertEqual(res1["chat_id"], 9999)
        self.assertTrue(qq.is_synthetic_gray_tip_id(res1["message_id"]))
        self.assertEqual(res1["text_content"], "Alice(100001)拍了拍Bob(100002)的ZOOT，-18w")

        # 2) Recording the exact same event again is idempotent (no duplicate row)
        res_dup = qq.record_gray_tip_notice(self.conn, poke_event)
        self.assertIsNotNone(res_dup)
        self.assertEqual(res_dup["message_id"], res1["message_id"])
        cnt = self.conn.execute(
            "SELECT COUNT(*) FROM messages WHERE chat_type='group' AND chat_id=9999 AND message_id=?",
            (res1["message_id"],),
        ).fetchone()[0]
        self.assertEqual(cnt, 1)

        # 3) _db_extrema ignores synthetic gray-tip IDs so OneBot pagination cursors stay real
        oldest_row, newest_row = qq._db_extrema(self.conn, "group", 9999)
        self.assertEqual(oldest_row["message_id"], 100001)
        self.assertEqual(newest_row["message_id"], 100002)

        # 4) query_cached_history includes the gray tip in chronological order and formats cleanly
        rows, _ = qq.query_cached_history(self.conn, "group", 9999, limit=10)
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[-1]["message_id"], res1["message_id"])
        line = qq.format_message_line(rows[-1], self.conn)
        self.assertIn("[灰字]: Alice(100001)拍了拍Bob(100002)的ZOOT，-18w", line)

        # 5) FTS5 search finds gray-tip content
        hits = qq.search_cached_messages(self.conn, "ZOOT", chat_type="group", chat_id=9999, limit=5)
        self.assertEqual(len(hits), 1)
        self.assertEqual(hits[0]["message_id"], res1["message_id"])

        # 6) Private poke resolves peer != self_id and supports action/suffix fallback
        priv_poke = {
            "post_type": "notice",
            "notice_type": "notify",
            "sub_type": "poke",
            "time": 1700000120,
            "self_id": 100001,
            "user_id": 100001,
            "target_id": 200001,
            "action": "戳了戳",
            "suffix": "的脑袋",
        }
        res_priv = qq.record_gray_tip_notice(self.conn, priv_poke)
        self.assertIsNotNone(res_priv)
        self.assertEqual(res_priv["chat_type"], "private")
        self.assertEqual(res_priv["chat_id"], 200001)
        self.assertIn("戳了戳", res_priv["text_content"])
        self.assertIn("的脑袋", res_priv["text_content"])

        # 7) Non-gray-tip notice (input_status) is ignored
        res_skip = qq.record_gray_tip_notice(
            self.conn,
            {"notice_type": "notify", "sub_type": "input_status", "user_id": 200001},
        )
        self.assertIsNone(res_skip)

        # 8) CLI subcommand record-notice --stdin works end-to-end
        parser = qq.build_parser()
        cli_event = {
            "notice_type": "notify",
            "sub_type": "title",
            "time": 1700000130,
            "group_id": 9999,
            "user_id": 100002,
            "title": "群主钦点",
        }
        args = parser.parse_args(["record-notice", "--stdin", "--json"])
        out_buf = io.StringIO()
        orig_open = qq.open_cache_db
        with patch.object(qq, "open_cache_db", side_effect=lambda: orig_open(self.db_path)), \
             patch("sys.stdin", io.StringIO(json.dumps(cli_event))), \
             patch("sys.stdout", out_buf):
            qq.cmd_record_notice(args)
        cli_got = json.loads(out_buf.getvalue())
        self.assertTrue(cli_got["recorded"])
        self.assertIn("群主钦点", cli_got["record"]["text_content"])


if __name__ == "__main__":
    unittest.main()
