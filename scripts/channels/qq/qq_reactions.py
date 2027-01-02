#!/usr/bin/env python3
"""QQ group message emoji-reaction catalog, synonym downgrade map, and strict validator.

Ground truth derived from live QQ / SnowLuma /fetch_sys_faces + /fetch_face_entity
and empirical QQ client rendering verification:
- QQ numeric system/super/hidden faces (emojiType=1): 349 verified IDs.
- QQ Unicode emojis (emojiType=2): 68 official emoji-pack items + 10 verified classics.
- Modern/unsupported Unicode emojis with exact QQ equivalents auto-downgrade cleanly.
- Unsupported emojis without a true synonym (e.g. 🤡, 🪵) are rejected explicitly.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
from typing import Any, Dict, List, Optional, Tuple


@dataclass(frozen=True)
class ReactionResolution:
    emoji_id: str
    label: str
    name: str
    kind: str  # "sys_face" | "unicode" | "raw_numeric"
    pack: str
    note: str
    fallback_from: Optional[str] = None
    fallback_note: Optional[str] = None


# Tuple schema: (id, name, pack_key, pack_label, is_super, note, aliases)
QQ_SYS_FACE_ROWS: Tuple[Tuple[int, str, str, str, bool, str, Tuple[str, ...]], ...] = (
    (0, '惊讶', 'classic', '小黄脸经典', False, '', ()),
    (1, '撇嘴', 'classic', '小黄脸经典', False, '', ()),
    (2, '色', 'classic', '小黄脸经典', False, '', ()),
    (3, '发呆', 'classic', '小黄脸经典', False, '', ()),
    (4, '得意', 'classic', '小黄脸经典', False, '', ()),
    (5, '流泪', 'super', '超级表情', True, '流泪超级大表情', ('大哭流泪',)),
    (6, '害羞', 'classic', '小黄脸经典', False, '', ()),
    (7, '闭嘴', 'classic', '小黄脸经典', False, '', ()),
    (8, '睡', 'classic', '小黄脸经典', False, '', ()),
    (9, '大哭', 'classic', '小黄脸经典', False, '', ()),
    (10, '尴尬', 'classic', '小黄脸经典', False, '', ()),
    (11, '发怒', 'classic', '小黄脸经典', False, '', ()),
    (12, '调皮', 'classic', '小黄脸经典', False, '', ()),
    (13, '呲牙', 'classic', '小黄脸经典', False, '', ()),
    (14, '微笑', 'classic', '小黄脸经典', False, '经典微笑（阴阳/礼貌）', ()),
    (15, '难过', 'classic', '小黄脸经典', False, '', ()),
    (16, '酷', 'classic', '小黄脸经典', False, '', ()),
    (18, '抓狂', 'classic', '小黄脸经典', False, '', ()),
    (19, '吐', 'classic', '小黄脸经典', False, '', ()),
    (20, '偷笑', 'classic', '小黄脸经典', False, '', ()),
    (21, '可爱', 'classic', '小黄脸经典', False, '', ()),
    (22, '白眼', 'classic', '小黄脸经典', False, '经典翻白眼', ('翻白眼',)),
    (23, '傲慢', 'classic', '小黄脸经典', False, '', ()),
    (24, '饥饿', 'classic', '小黄脸经典', False, '', ()),
    (25, '困', 'classic', '小黄脸经典', False, '', ()),
    (26, '惊恐', 'classic', '小黄脸经典', False, '', ()),
    (27, '流汗', 'classic', '小黄脸经典', False, '', ()),
    (28, '憨笑', 'classic', '小黄脸经典', False, '', ()),
    (29, '悠闲', 'classic', '小黄脸经典', False, '', ()),
    (30, '奋斗', 'classic', '小黄脸经典', False, '', ()),
    (31, '咒骂', 'classic', '小黄脸经典', False, '', ()),
    (32, '疑问', 'classic', '小黄脸经典', False, '', ()),
    (33, '嘘', 'classic', '小黄脸经典', False, '', ()),
    (34, '晕', 'classic', '小黄脸经典', False, '', ()),
    (35, '折磨', 'classic', '小黄脸经典', False, '', ()),
    (36, '衰', 'classic', '小黄脸经典', False, '', ()),
    (37, '骷髅', 'classic', '小黄脸经典', False, '经典骷髅头（对应💀）', ('骷髅头',)),
    (38, '敲打', 'classic', '小黄脸经典', False, '', ()),
    (39, '再见', 'classic', '小黄脸经典', False, '', ()),
    (41, '发抖', 'classic', '小黄脸经典', False, '', ()),
    (42, '爱情', 'classic', '小黄脸经典', False, '', ()),
    (43, '跳跳', 'classic', '小黄脸经典', False, '', ()),
    (46, '猪头', 'classic', '小黄脸经典', False, '', ()),
    (49, '拥抱', 'classic', '小黄脸经典', False, '经典拥抱（对应🤗/🫂）', ('抱抱',)),
    (53, '蛋糕', 'super', '超级表情', True, '生日蛋糕超级表情', ()),
    (55, '炸弹', 'hidden', '隐藏表情(仅接口)', False, '仅接口隐藏表情', ()),
    (56, '刀', 'classic', '小黄脸经典', False, '', ()),
    (59, '便便', 'classic', '小黄脸经典', False, '', ()),
    (60, '咖啡', 'classic', '小黄脸经典', False, '', ()),
    (63, '玫瑰', 'classic', '小黄脸经典', False, '', ()),
    (64, '凋谢', 'classic', '小黄脸经典', False, '', ()),
    (66, '爱心', 'classic', '小黄脸经典', False, '经典红心（对应❤️）', ('红心', '心')),
    (67, '心碎', 'classic', '小黄脸经典', False, '经典心碎（对应💔）', ()),
    (74, '太阳', 'super', '超级表情', True, '超级表情', ()),
    (75, '月亮', 'super', '超级表情', True, '超级表情', ()),
    (76, '赞', 'classic', '小黄脸经典', False, '经典大拇指赞', ('大拇指', '强')),
    (77, '踩', 'classic', '小黄脸经典', False, '经典踩/弱', ('弱',)),
    (78, '握手', 'classic', '小黄脸经典', False, '经典握手（对应🤝）', ()),
    (79, '胜利', 'classic', '小黄脸经典', False, '', ()),
    (85, '飞吻', 'classic', '小黄脸经典', False, '', ()),
    (86, '怄火', 'classic', '小黄脸经典', False, '', ()),
    (89, '西瓜', 'classic', '小黄脸经典', False, '', ()),
    (96, '冷汗', 'classic', '小黄脸经典', False, '', ()),
    (97, '擦汗', 'classic', '小黄脸经典', False, '', ()),
    (98, '抠鼻', 'classic', '小黄脸经典', False, '', ()),
    (99, '鼓掌', 'classic', '小黄脸经典', False, '', ()),
    (100, '糗大了', 'classic', '小黄脸经典', False, '', ()),
    (101, '坏笑', 'classic', '小黄脸经典', False, '', ()),
    (102, '左哼哼', 'classic', '小黄脸经典', False, '', ()),
    (103, '右哼哼', 'classic', '小黄脸经典', False, '', ()),
    (104, '哈欠', 'classic', '小黄脸经典', False, '', ()),
    (105, '鄙视', 'classic', '小黄脸经典', False, '', ()),
    (106, '委屈', 'classic', '小黄脸经典', False, '', ()),
    (107, '快哭了', 'classic', '小黄脸经典', False, '快哭了（对应🥹）', ('感动含泪',)),
    (108, '阴险', 'classic', '小黄脸经典', False, '', ()),
    (109, '左亲亲', 'classic', '小黄脸经典', False, '', ()),
    (110, '吓', 'classic', '小黄脸经典', False, '', ()),
    (111, '可怜', 'classic', '小黄脸经典', False, '委屈可怜（对应🥺）', ('委屈巴巴',)),
    (112, '菜刀', 'classic', '小黄脸经典', False, '', ()),
    (114, '篮球', 'super', '超级表情', True, '超级表情', ()),
    (116, '示爱', 'classic', '小黄脸经典', False, '', ()),
    (118, '抱拳', 'classic', '小黄脸经典', False, '', ()),
    (119, '勾引', 'classic', '小黄脸经典', False, '', ()),
    (120, '拳头', 'classic', '小黄脸经典', False, '', ()),
    (121, '差劲', 'classic', '小黄脸经典', False, '', ()),
    (123, 'NO', 'classic', '小黄脸经典', False, '', ()),
    (124, 'OK', 'classic', '小黄脸经典', False, '', ()),
    (125, '转圈', 'classic', '小黄脸经典', False, '', ()),
    (129, '挥手', 'classic', '小黄脸经典', False, '', ()),
    (137, '鞭炮', 'super', '超级表情', True, '超级表情', ()),
    (144, '喝彩', 'classic', '小黄脸经典', False, '', ()),
    (146, '爆筋', 'classic', '小黄脸经典', False, '', ()),
    (147, '棒棒糖', 'classic', '小黄脸经典', False, '', ()),
    (148, '喝奶', 'hidden', '隐藏表情(仅接口)', False, '仅接口隐藏表情', ()),
    (169, '手枪', 'classic', '小黄脸经典', False, '', ()),
    (171, '茶', 'classic', '小黄脸经典', False, '', ()),
    (172, '眨眼睛', 'classic', '小黄脸经典', False, '', ()),
    (173, '泪奔', 'classic', '小黄脸经典', False, '', ()),
    (174, '无奈', 'classic', '小黄脸经典', False, '', ()),
    (175, '卖萌', 'classic', '小黄脸经典', False, '', ()),
    (176, '小纠结', 'classic', '小黄脸经典', False, '', ()),
    (177, '喷血', 'classic', '小黄脸经典', False, '', ()),
    (178, '斜眼笑', 'classic', '小黄脸经典', False, '阴阳斜眼笑', ()),
    (179, 'doge', 'classic', '小黄脸经典', False, '经典狗头保命', ('狗头',)),
    (181, '戳一戳', 'super', '超级表情', True, '超级戳一戳', ()),
    (182, '笑哭', 'classic', '小黄脸经典', False, '经典笑哭', ()),
    (183, '我最美', 'classic', '小黄脸经典', False, '', ()),
    (185, '羊驼', 'classic', '小黄脸经典', False, '', ()),
    (187, '幽灵', 'classic', '小黄脸经典', False, '', ()),
    (201, '点赞', 'classic', '小黄脸经典', False, '小红心点赞', ()),
    (212, '托腮', 'classic', '小黄脸经典', False, '', ()),
    (262, '脑阔疼', 'classic', '小黄脸经典', False, '', ()),
    (263, '沧桑', 'classic', '小黄脸经典', False, '', ()),
    (264, '捂脸', 'classic', '小黄脸经典', False, '经典捂脸（对应🤦）', ()),
    (265, '辣眼睛', 'classic', '小黄脸经典', False, '', ()),
    (266, '哦哟', 'classic', '小黄脸经典', False, '', ()),
    (267, '头秃', 'classic', '小黄脸经典', False, '', ()),
    (268, '问号脸', 'classic', '小黄脸经典', False, '满头问号脸', ()),
    (269, '暗中观察', 'classic', '小黄脸经典', False, '暗中观察/偷看（对应🫣）', ('偷看',)),
    (270, 'emm', 'classic', '小黄脸经典', False, '', ()),
    (271, '吃瓜', 'classic', '小黄脸经典', False, '前排吃瓜', ()),
    (272, '呵呵哒', 'classic', '小黄脸经典', False, '阴阳呵呵哒', ()),
    (273, '我酸了', 'classic', '小黄脸经典', False, '', ()),
    (277, '汪汪', 'classic', '小黄脸经典', False, '', ()),
    (281, '无眼笑', 'classic', '小黄脸经典', False, '', ()),
    (282, '敬礼', 'classic', '小黄脸经典', False, '敬礼（对应🫡）', ()),
    (283, '狂笑', 'classic', '小黄脸经典', False, '仰天狂笑', ()),
    (284, '面无表情', 'classic', '小黄脸经典', False, '', ()),
    (285, '摸鱼', 'classic', '小黄脸经典', False, '上班摸鱼', ()),
    (286, '魔鬼笑', 'classic', '小黄脸经典', False, '', ()),
    (287, '哦', 'classic', '小黄脸经典', False, '', ()),
    (289, '睁眼', 'classic', '小黄脸经典', False, '', ()),
    (293, '摸锦鲤', 'classic', '小黄脸经典', False, '吸欧气摸锦鲤', ('欧气', '锦鲤')),
    (294, '期待', 'classic', '小黄脸经典', False, '', ()),
    (295, '拿到红包', 'classic', '小黄脸经典', False, '', ()),
    (297, '拜谢', 'classic', '小黄脸经典', False, '', ()),
    (298, '元宝', 'classic', '小黄脸经典', False, '', ()),
    (299, '牛啊', 'classic', '小黄脸经典', False, '', ()),
    (300, '胖三斤', 'classic', '小黄脸经典', False, '', ()),
    (302, '左拜年', 'classic', '小黄脸经典', False, '', ()),
    (303, '右拜年', 'classic', '小黄脸经典', False, '', ()),
    (305, '右亲亲', 'classic', '小黄脸经典', False, '', ()),
    (306, '牛气冲天', 'classic', '小黄脸经典', False, '', ()),
    (307, '喵喵', 'classic', '小黄脸经典', False, '', ()),
    (311, '打call', 'super', '超级表情', True, '应援打call（超级表情）', ('应援', '打CALL')),
    (312, '变形', 'super', '超级表情', True, '超级表情', ()),
    (314, '仔细分析', 'super', '超级表情', True, '推眼镜仔细分析（对应🤔）', ('思考', '分析')),
    (317, '菜汪', 'super', '超级表情', True, '菜狗/菜汪', ('菜狗',)),
    (318, '崇拜', 'super', '超级表情', True, '星星眼崇拜（对应🤩）', ('星星眼',)),
    (319, '比心', 'super', '超级表情', True, '双手比心（对应🫶/🫰）', ()),
    (320, '庆祝', 'super', '超级表情', True, '撒花庆祝（对应🥳）', ('撒花',)),
    (323, '嫌弃', 'classic', '小黄脸经典', False, '', ()),
    (324, '吃糖', 'super', '超级表情', True, '超级表情', ()),
    (325, '惊吓', 'super', '超级表情', True, '超级表情', ()),
    (326, '生气', 'super', '超级表情', True, '超级表情', ()),
    (332, '举牌牌', 'classic', '小黄脸经典', False, '', ()),
    (333, '烟花', 'super', '超级表情', True, '超级表情', ()),
    (334, '虎虎生威', 'classic', '小黄脸经典', False, '', ()),
    (336, '豹富', 'classic', '小黄脸经典', False, '', ()),
    (337, '花朵脸', 'super', '超级表情', True, '超级表情', ()),
    (338, '我想开了', 'super', '超级表情', True, '佛系我想开了', ()),
    (339, '舔屏', 'super', '超级表情', True, '超级表情', ()),
    (341, '打招呼', 'super', '超级表情', True, '超级表情', ()),
    (342, '酸Q', 'super', '超级表情', True, '谢谢/酸Q', ('栓Q', '谢谢')),
    (343, '我方了', 'super', '超级表情', True, '超级表情', ()),
    (344, '大怨种', 'super', '超级表情', True, '大怨种（调侃/自嘲）', ('怨种',)),
    (345, '红包多多', 'super', '超级表情', True, '超级表情', ()),
    (346, '你真棒棒', 'super', '超级表情', True, '超级表情', ()),
    (347, '大展宏兔', 'classic', '小黄脸经典', False, '', ()),
    (349, '坚强', 'super', '超级表情', True, '超级表情', ()),
    (350, '贴贴', 'super', '超级表情', True, '软萌贴贴', ()),
    (351, '敲敲', 'super', '超级表情', True, '超级表情', ()),
    (352, '咦', 'classic', '小黄脸经典', False, '', ()),
    (353, '拜托', 'classic', '小黄脸经典', False, '', ()),
    (354, '尊嘟假嘟', 'classic', '小黄脸经典', False, '尊嘟假嘟/真的假的', ('真的假的',)),
    (355, '耶', 'classic', '小黄脸经典', False, '', ()),
    (356, '666', 'classic', '小黄脸经典', False, '666/太强了', ()),
    (357, '裂开', 'classic', '小黄脸经典', False, '心态裂开（对应🤯）', ('炸裂', '心态崩了')),
    (358, '骰子', 'ip', 'MagicFace', True, '随机骰子（MagicFace）', ()),
    (359, '包剪锤', 'ip', 'MagicFace', True, '石头剪刀布（MagicFace）', ('石头剪刀布', '猜拳')),
    (360, '亲亲', 'ip', '汪汪', True, '汪汪系列超级表情', ()),
    (361, '狗狗笑哭', 'ip', '汪汪', True, '汪汪狗狗笑哭', ()),
    (362, '好兄弟', 'ip', '汪汪', True, '汪汪系列超级表情', ()),
    (363, '狗狗可怜', 'ip', '汪汪', True, '汪汪系列超级表情', ()),
    (364, '超级赞', 'ip', '汪汪', True, '汪汪超级赞', ()),
    (365, '狗狗生气', 'ip', '汪汪', True, '汪汪系列超级表情', ()),
    (366, '芒狗', 'ip', '汪汪', True, '汪汪系列超级表情', ()),
    (367, '狗狗疑问', 'ip', '汪汪', True, '汪汪系列超级表情', ()),
    (368, '奥特笑哭', 'ip', '噗噗星人', True, '噗噗星人奥特笑哭', ()),
    (369, '彩虹', 'ip', '噗噗星人', True, '噗噗星人系列超级表情', ()),
    (370, '祝贺', 'ip', '噗噗星人', True, '噗噗星人系列超级表情', ()),
    (371, '冒泡', 'ip', '噗噗星人', True, '噗噗星人系列超级表情', ()),
    (372, '气呼呼', 'ip', '噗噗星人', True, '噗噗星人系列超级表情', ()),
    (373, '忙', 'ip', '噗噗星人', True, '噗噗星人系列超级表情', ()),
    (374, '波波流泪', 'ip', '噗噗星人', True, '噗噗星人系列超级表情', ()),
    (375, '超级鼓掌', 'ip', '噗噗星人', True, '噗噗星人系列超级表情', ()),
    (376, '跺脚', 'ip', '企鹅', True, '企鹅系列超级表情', ()),
    (377, '嗨', 'ip', '企鹅', True, '企鹅系列超级表情', ()),
    (378, '企鹅笑哭', 'ip', '企鹅', True, '企鹅笑哭', ()),
    (379, '企鹅流泪', 'ip', '企鹅', True, '企鹅系列超级表情', ()),
    (380, '真棒', 'ip', '企鹅', True, '企鹅系列超级表情', ()),
    (381, '路过', 'ip', '企鹅', True, '企鹅系列超级表情', ()),
    (382, 'emo', 'ip', '企鹅', True, '企鹅emo/玉玉了', ('玉玉',)),
    (383, '企鹅爱心', 'ip', '企鹅', True, '企鹅系列超级表情', ()),
    (384, '晚安', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (385, '太气了', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (386, '呜呜呜', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (387, '太好笑', 'super', 'QQ黄脸超级', True, '滚动笑哭超级表情（对应🤣，藏在QQ黄脸组）', ('滚动笑哭', '满地打滚', '笑到打滚', '笑死')),
    (388, '太头疼', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (389, '太赞了', 'super', 'QQ黄脸超级', True, '太赞了超级表情', ()),
    (390, '太头秃', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (391, '太沧桑', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (392, '龙年快乐', 'super', '超级表情', True, '超级表情', ('龙年', '龙年平安', '龙年大吉', '龙年好运', '龙年吉祥', '龙年行大运', '龙华富贵')),
    (393, '新年中龙', 'super', '超级表情', True, '超级表情', ()),
    (394, '新年大龙', 'super', '超级表情', True, '超级表情', ()),
    (395, '略略略', 'super', '超级表情', True, '超级表情', ()),
    (396, '狼狗', 'ip', '汪汪', True, '汪汪系列超级表情', ()),
    (397, '抛媚眼', 'ip', '汪汪', True, '汪汪系列超级表情', ()),
    (398, '超级ok', 'ip', '噗噗星人', True, '噗噗星人超级ok', ()),
    (399, 'tui', 'ip', '噗噗星人', True, '噗噗星人系列超级表情', ()),
    (400, '快乐', 'ip', '企鹅', True, '企鹅系列超级表情', ()),
    (401, '超级转圈', 'ip', '企鹅', True, '企鹅超级转圈', ()),
    (402, '别说话', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (403, '出去玩', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (404, '闪亮登场', 'ip', '喜花妮', True, '喜花妮闪亮登场', ()),
    (405, '好运来', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (406, '姐是女王', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (407, '我听听', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (408, '臭美', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (409, '送你花花', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (410, '么么哒', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (411, '一起嗨', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (412, '开心', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (413, '摇起来', 'ip', '喜花妮', True, '喜花妮系列超级表情', ()),
    (415, '划龙舟', 'super', '超级表情', True, '超级表情', ('端午', '端午快乐', '端午安康', '粽子')),
    (416, '中龙舟', 'super', '超级表情', True, '超级表情', ()),
    (417, '大龙舟', 'super', '超级表情', True, '超级表情', ()),
    (418, '填罐罐', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (419, '火车', 'super', '超级表情', True, '超级表情', ('国庆', '国庆快乐')),
    (420, '中火车', 'super', '超级表情', True, '超级表情', ()),
    (421, '大火车', 'super', '超级表情', True, '超级表情', ()),
    (422, '粽于等到你', 'hidden', '隐藏表情(面板)', True, '面板隐藏超级表情', ()),
    (423, '复兴号', 'hidden', '隐藏表情(面板)', True, '面板隐藏超级表情', ()),
    (424, '续标识', 'super', '超级表情', True, '续火/小火苗超级表情', ('续火', '火苗', '火花')),
    (425, '求放过', 'super', '超级表情', True, '求放过/饶了我吧', ()),
    (426, '玩火', 'super', '超级表情', True, '超级表情', ()),
    (427, '偷感', 'super', '超级表情', True, '偷感很重', ()),
    (428, '收到', 'classic', '小黄脸经典', False, '收到/明白', ()),
    (429, '蛇年快乐', 'super', '超级表情', True, '超级表情', ()),
    (430, '蛇身', 'super', '超级表情', True, '超级表情', ()),
    (431, '蛇尾', 'super', '超级表情', True, '超级表情', ()),
    (432, '灵蛇献瑞', 'hidden', '隐藏表情(面板)', True, '面板隐藏超级表情', ()),
    (433, '大鸽', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (434, '鸽来了', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (435, '关我鸟事', 'hidden', '隐藏表情(仅接口)', True, '鸽子系列·仅接口隐藏', ('关我屁事',)),
    (436, '跟鸽走', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (437, '鸽鸽生气', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (438, '可靠', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (439, '鸽瞅瞅', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (440, '鸽喜欢', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (441, '相信鸽', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (442, '鸽王', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (449, '+1', 'hidden', '隐藏表情(仅接口)', False, '+1（仅接口隐藏）', ('加一', '加1')),
    (450, '撇嘴', 'super', 'QQ黄脸超级', True, '超级大表情版撇嘴', ('超级撇嘴',)),
    (451, '色', 'super', 'QQ黄脸超级', True, '超级大表情版色', ('超级色',)),
    (452, '微笑', 'super', 'QQ黄脸超级', True, '超级大表情版微笑', ('超级微笑',)),
    (453, '发呆', 'super', 'QQ黄脸超级', True, '超级大表情版发呆', ('超级发呆',)),
    (454, '得意', 'super', 'QQ黄脸超级', True, '超级大表情版得意', ('超级得意',)),
    (455, '害羞', 'super', 'QQ黄脸超级', True, '超级大表情版害羞', ('超级害羞',)),
    (456, '闭嘴', 'super', 'QQ黄脸超级', True, '超级大表情版闭嘴', ('超级闭嘴',)),
    (457, '睡', 'super', 'QQ黄脸超级', True, '超级大表情版睡', ('超级睡',)),
    (458, '我吗', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (459, '优雅', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (460, '硬撑', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (461, '宕机', 'super', 'QQ黄脸超级', True, '大脑宕机（对应🫥）', ('卡死', '脑子空了')),
    (462, '无语', 'super', 'QQ黄脸超级', True, '彻底无语（对应🫤）', ()),
    (463, '新年快乐', 'super', 'QQ黄脸超级', True, '超级表情', ('新年', '春节', '新春', '春节快乐', '过年', '恭喜发财')),
    (464, '马上到', 'super', 'QQ黄脸超级', True, '超级表情', ('马上来', '马年', '马到成功', '开车', '开跑车', '跑车', '马上')),
    (465, '拆红包', 'super', 'QQ黄脸超级', True, '超级表情', ('大红包', '红包', '大气', '大方')),
    (466, '羞羞哒', 'super', 'QQ黄脸超级', True, '超级表情', ('害羞', '羞涩', '羞羞', '坏笑')),
    (467, '摇花手', 'super', 'QQ黄脸超级', True, '摇花手/社会摇', ('杀马特', '非主流', '摇子', '跳舞', '社会摇')),
    (468, '失眠', 'super', 'QQ黄脸超级', True, '超级表情', ('睡不着', '辗转反侧', '夜不能寐', '睡眠障碍', '神经衰弱', '睡眠差')),
    (469, '坚毅', 'super', 'QQ黄脸超级', True, '西格玛/下颌线坚毅脸', ('西格玛', '下颌线')),
    (470, '马到成功', 'classic', '小黄脸经典', False, '', ()),
    (471, '深情', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (472, '心动', 'super', '超级表情', True, '满屏心动（对应🥰）', ()),
    (473, '爱意', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (474, '给你一拳', 'super', '超级表情', True, '给你一拳', ('一拳',)),
    (475, '干饭', 'super', '超级表情', True, '干饭人开吃', ()),
    (476, '不是吧', 'super', '超级表情', True, '不是吧/震惊（超级表情）', ()),
    (477, '你懂的', 'super', '超级表情', True, '你懂的/懂的都懂', ()),
    (478, '对的对的', 'super', '超级表情', True, '对的对的/赞同', ()),
    (479, '不对不对', 'super', '超级表情', True, '不对不对/否定', ()),
    (480, '散味儿', 'super', '超级表情', True, '散味儿/收收味', ('收收味',)),
    (481, '学习', 'super', '超级表情', True, '超级表情', ()),
    (482, '热化了', 'super', '超级表情', True, '热化了/融化了（对应🫠/🥵）', ('融化',)),
    (483, '略', 'super', '超级表情', True, '超级表情', ()),
    (484, '比爱心', 'super', '超级表情', True, '超级表情', ()),
    (485, '开学啦', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (486, '开学啦2', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (487, '开学啦3', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (488, '开学大吉', 'hidden', '隐藏表情(面板)', True, '面板隐藏超级表情', ()),
    (489, '知识增加', 'hidden', '隐藏表情(仅接口)', True, '知识增加（仅接口隐藏）', ('涨知识',)),
    (490, '能送我吗', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (491, '自信学霸', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (492, '让我细品', 'hidden', '隐藏表情(仅接口)', True, '让我细品（仅接口隐藏，对应🧐）', ('细品',)),
    (493, '又是早八', 'hidden', '隐藏表情(仅接口)', True, '又是早八（仅接口隐藏）', ('早八',)),
    (494, '举杯邀月', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (495, '兔来', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (496, '阴晴圆缺', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (497, '休假了', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (498, '中!', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (499, '观月C位', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (500, '秋秋赏月', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (501, '秋秋之约', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (502, '秋秋泛舟', 'super', 'QQ黄脸超级', True, '超级表情', ()),
    (503, '秋愿达成', 'hidden', '隐藏表情(面板)', True, '面板隐藏超级表情', ()),
    (504, '同你玩', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (505, '送花花', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (506, '捡到宝了', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (507, '被发现了', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (508, '马可波罗', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (509, '李白', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (510, '妲己', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (511, '朵莉亚', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (512, '王者召唤', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (513, '王者开大', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (514, '王者连招', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (515, '王者再战', 'hidden', '隐藏表情(面板)', True, '面板隐藏超级表情', ()),
    (524, '朵莉亚', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (525, '收到收到', 'hidden', '隐藏表情(仅接口)', False, '收到收到（仅接口隐藏）', ()),
    (526, '欢迎', 'hidden', '隐藏表情(仅接口)', False, '仅接口隐藏表情', ()),
    (527, '加一加一', 'hidden', '隐藏表情(仅接口)', False, '加一加一（仅接口隐藏）', ()),
    (528, '雷神', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (529, '史蒂夫', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (530, '隐形女', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (531, '镭射眼', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (532, '英雄集结', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (533, '一触即发', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (534, '英雄大招', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (535, '决战时刻', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (536, '秋秋跨年', 'hidden', '隐藏表情(仅接口)', True, '仅接口隐藏超级表情', ()),
    (538, '转圈圈', 'hidden', '隐藏表情(仅接口)', False, '转圈圈（仅接口隐藏）', ()),
    (539, '起来嗨', 'hidden', '隐藏表情(仅接口)', False, '仅接口隐藏表情', ()),
    (540, '看烟花', 'hidden', '隐藏表情(仅接口)', False, '仅接口隐藏表情', ()),
    (541, '期待跨年', 'hidden', '隐藏表情(仅接口)', False, '仅接口隐藏表情', ()),
    (542, '发发发', 'hidden', '隐藏表情(仅接口)', False, '仅接口隐藏表情', ()),
    (543, '元旦快乐', 'hidden', '隐藏表情(仅接口)', False, '元旦快乐（仅接口隐藏）', ()),
    (544, '好运加持', 'hidden', '隐藏表情(仅接口)', False, '好运加持（仅接口隐藏）', ()),
)


# Verified QQ-renderable Unicode emojis (emojiType=2).
# Tuple schema: (codepoint, char, name, note)
QQ_UNICODE_ROWS: Tuple[Tuple[int, str, str, str], ...] = (
    (9728, '☀', '晴天', 'QQ官方白名单/晴天'),
    (9749, '☕', '咖啡', 'QQ官方白名单/咖啡'),
    (9786, '☺', '可爱', 'QQ官方白名单/可爱'),
    (9989, '✅', '通过', '实测可渲染/绿勾完成'),
    (10024, '✨', '闪光', 'QQ官方白名单/闪光'),
    (10060, '❌', '不行', '实测可渲染/红叉拒绝'),
    (10067, '❓', '红问号', '实测可渲染/疑问问号'),
    (10068, '❔', '问号', 'QQ官方白名单/问号'),
    (11088, '⭐', '星星', '实测可渲染/收藏星星'),
    (12951, '㊗', '祝', '实测可渲染/祝福'),
    (127801, '🌹', '玫瑰', 'QQ官方白名单/玫瑰'),
    (127817, '🍉', '西瓜', 'QQ官方白名单/西瓜'),
    (127822, '🍎', '苹果', 'QQ官方白名单/苹果'),
    (127827, '🍓', '草莓', 'QQ官方白名单/草莓'),
    (127836, '🍜', '拉面', 'QQ官方白名单/拉面'),
    (127838, '🍞', '面包', 'QQ官方白名单/面包'),
    (127847, '🍧', '刨冰', 'QQ官方白名单/刨冰'),
    (127866, '🍺', '啤酒', 'QQ官方白名单/啤酒'),
    (127867, '🍻', '干杯', 'QQ官方白名单/干杯'),
    (127881, '🎉', '庆祝', 'QQ官方白名单/庆祝'),
    (127978, '🏪', '便利店', 'QQ官方白名单/便利店'),
    (128014, '🐎', '骑马', 'QQ官方白名单/骑马'),
    (128020, '🐔', '公鸡', 'QQ官方白名单/公鸡'),
    (128027, '🐛', '虫', 'QQ官方白名单/虫'),
    (128046, '🐮', '牛', 'QQ官方白名单/牛'),
    (128049, '🐱', '猫猫', '实测可渲染/猫咪'),
    (128051, '🐳', '鲸鱼', 'QQ官方白名单/鲸鱼'),
    (128053, '🐵', '猴', 'QQ官方白名单/猴'),
    (128054, '🐶', '狗', 'QQ官方白名单/狗'),
    (128055, '🐷', '猪', 'QQ官方白名单/猪'),
    (128056, '🐸', '青蛙', 'QQ官方白名单/青蛙'),
    (128064, '👀', '眼睛', 'QQ官方白名单/眼睛'),
    (128070, '👆', '向上', 'QQ官方白名单/向上'),
    (128074, '👊', '拳头', 'QQ官方白名单/拳头'),
    (128076, '👌', '好的', 'QQ官方白名单/好的'),
    (128077, '👍', '厉害', 'QQ官方白名单/厉害'),
    (128078, '👎', '鄙视', 'QQ官方白名单/鄙视'),
    (128079, '👏', '鼓掌', 'QQ官方白名单/鼓掌'),
    (128089, '👙', '比基尼', '实测可渲染'),
    (128098, '👢', '靴子', 'QQ官方白名单/靴子'),
    (128102, '👦', '男孩', 'QQ官方白名单/男孩'),
    (128103, '👧', '女孩', 'QQ官方白名单/女孩'),
    (128104, '👨', '男人', '实测可渲染'),
    (128123, '👻', '幽灵', 'QQ官方白名单/幽灵'),
    (128137, '💉', '打针', 'QQ官方白名单/打针'),
    (128147, '💓', '爱心', 'QQ官方白名单/爱心'),
    (128157, '💝', '礼物', 'QQ官方白名单/礼物'),
    (128163, '💣', '炸弹', 'QQ官方白名单/炸弹'),
    (128164, '💤', '睡觉', 'QQ官方白名单/睡觉'),
    (128166, '💦', '水', 'QQ官方白名单/水'),
    (128168, '💨', '吹气', 'QQ官方白名单/吹气'),
    (128169, '💩', '便便', 'QQ官方白名单/便便'),
    (128170, '💪', '肌肉', 'QQ官方白名单/肌肉'),
    (128175, '💯', '满分', '实测可渲染/100分'),
    (128235, '📫', '邮箱', 'QQ官方白名单/邮箱'),
    (128293, '🔥', '火', 'QQ官方白名单/火'),
    (128299, '🔫', '手枪', 'QQ官方白名单/手枪'),
    (128513, '😁', '呲牙', 'QQ官方白名单/呲牙'),
    (128514, '😂', '激动', 'QQ官方白名单/激动'),
    (128516, '😄', '高兴', 'QQ官方白名单/高兴'),
    (128522, '😊', '嘿嘿', 'QQ官方白名单/嘿嘿'),
    (128524, '😌', '羞涩', 'QQ官方白名单/羞涩'),
    (128525, '😍', '花痴', 'QQ官方白名单/花痴'),
    (128526, '😎', '墨镜酷', '实测可渲染/酷'),
    (128527, '😏', '哼哼', 'QQ官方白名单/哼哼'),
    (128530, '😒', '不屑', 'QQ官方白名单/不屑'),
    (128531, '😓', '汗', 'QQ官方白名单/汗'),
    (128532, '😔', '失落', 'QQ官方白名单/失落'),
    (128536, '😘', '飞吻', 'QQ官方白名单/飞吻'),
    (128538, '😚', '亲亲', 'QQ官方白名单/亲亲'),
    (128540, '😜', '淘气', 'QQ官方白名单/淘气'),
    (128541, '😝', '吐舌', 'QQ官方白名单/吐舌'),
    (128557, '😭', '大哭', 'QQ官方白名单/大哭'),
    (128560, '😰', '紧张', 'QQ官方白名单/紧张'),
    (128561, '😱', '害怕', 'QQ官方白名单/害怕'),
    (128563, '😳', '瞪眼', 'QQ官方白名单/瞪眼'),
    (128591, '🙏', '合十', 'QQ官方白名单/合十'),
    (128684, '🚬', '吸烟', 'QQ官方白名单/吸烟'),
)


# Semantic synonym downgrades for modern / QQ-unrenderable Unicode emojis.
# Only strict synonyms are mapped; unsupported emojis without an exact QQ equivalent
# (e.g. 🤡, 🪵, 🥑) are deliberately omitted so they are rejected with a clear message.
# Tuple schema: (source_emoji, target_id_str, reason_note)
EMOJI_FALLBACK_ROWS: Tuple[Tuple[str, str, str], ...] = (
    # Laughing / crying / happy
    ("🤣", "387", "QQ滚动笑哭超级表情(太好笑)"),
    ("🥹", "107", "QQ经典快哭了"),
    ("🥺", "111", "QQ经典可怜"),
    ("🥲", "182", "QQ经典笑哭"),
    ("🤭", "20", "QQ经典偷笑"),
    ("🤪", "12", "QQ经典调皮"),
    ("🥳", "320", "QQ庆祝超级表情"),
    ("🤩", "318", "QQ崇拜超级表情"),
    ("🥰", "472", "QQ心动超级表情"),
    ("🤗", "49", "QQ经典拥抱"),
    ("🫂", "49", "QQ经典拥抱"),
    ("🫠", "482", "QQ热化了超级表情"),
    ("🥵", "482", "QQ热化了超级表情"),
    ("🤑", "298", "QQ经典元宝"),
    # Thinking / questioning / speechless / shocked
    ("🤔", "314", "QQ仔细分析超级表情"),
    ("🧐", "492", "QQ隐藏表情让我细品"),
    ("🤨", "268", "QQ经典问号脸"),
    ("🙄", "22", "QQ经典白眼"),
    ("🤷", "174", "QQ经典无奈"),
    ("🤷‍♂️", "174", "QQ经典无奈"),
    ("🤷‍♀️", "174", "QQ经典无奈"),
    ("😮‍💨", "174", "QQ经典无奈"),
    ("🤦", "264", "QQ经典捂脸"),
    ("🤦‍♂️", "264", "QQ经典捂脸"),
    ("🤦‍♀️", "264", "QQ经典捂脸"),
    ("🤯", "357", "QQ经典裂开"),
    ("🤬", "31", "QQ经典咒骂"),
    ("🤮", "19", "QQ经典吐"),
    ("🤢", "19", "QQ经典吐"),
    ("🥶", "41", "QQ经典发抖"),
    ("🫨", "41", "QQ经典发抖"),
    ("🥱", "104", "QQ经典哈欠"),
    ("🤫", "33", "QQ经典嘘"),
    ("🤐", "7", "QQ经典闭嘴"),
    ("🫡", "282", "QQ经典敬礼"),
    ("🫣", "269", "QQ经典暗中观察"),
    ("🫢", "0", "QQ经典惊讶"),
    ("🫥", "461", "QQ宕机超级表情"),
    ("🫤", "462", "QQ无语超级表情"),
    ("😵‍💫", "34", "QQ经典晕"),
    ("😵", "34", "QQ经典晕"),
    # Hearts / hands / classic faces safer as QQ native faces
    ("❤️", "66", "QQ客户端不渲染U+2764，降挡为QQ经典红心"),
    ("❣️", "66", "降挡为QQ经典红心"),
    ("🩷", "66", "降挡为QQ经典红心"),
    ("💖", "66", "降挡为QQ经典红心"),
    ("💗", "66", "降挡为QQ经典红心"),
    ("💕", "66", "降挡为QQ经典红心"),
    ("💞", "66", "降挡为QQ经典红心"),
    ("❤️‍🔥", "472", "降挡为QQ心动超级表情"),
    ("💔", "67", "QQ经典心碎"),
    ("🫶", "319", "QQ比心超级表情"),
    ("🫰", "319", "QQ比心超级表情"),
    ("🤝", "78", "QQ经典握手"),
    ("🤙", "356", "QQ经典666"),
    ("✌️", "79", "QQ经典胜利"),
    ("👋", "129", "QQ经典挥手"),
    ("🙌", "144", "QQ经典喝彩"),
    ("🤛", "120", "QQ经典拳头"),
    ("🤜", "120", "QQ经典拳头"),
    ("💀", "37", "QQ经典骷髅"),
    ("😅", "27", "QQ经典流汗"),
    ("😡", "11", "QQ经典发怒"),
    ("😠", "11", "QQ经典发怒"),
    ("😢", "5", "QQ流泪超级表情"),
    ("😴", "8", "QQ经典睡"),
    ("😐", "284", "QQ经典面无表情"),
    ("😑", "284", "QQ经典面无表情"),
    # Objects / food / festivals
    ("🥂", "127867", "降挡为QQ官方emoji干杯🍻"),
    ("🎂", "53", "QQ蛋糕超级表情"),
    ("🧨", "137", "QQ鞭炮超级表情"),
    ("🎆", "333", "QQ烟花超级表情"),
    ("🧧", "295", "QQ经典拿到红包"),
    ("🍵", "171", "QQ经典茶"),
    ("🍭", "147", "QQ经典棒棒糖"),
    ("🍬", "324", "QQ吃糖超级表情"),
    ("🏀", "114", "QQ篮球超级表情"),
    ("🎲", "358", "QQ骰子MagicFace"),
    ("🌙", "75", "QQ月亮超级表情"),
    ("🥀", "64", "QQ经典凋谢"),
    ("🔪", "112", "QQ经典菜刀"),
)

RECOMMENDED_SYS_IDS: Tuple[int, ...] = (
    387, 476, 311, 424, 350, 319, 472, 478, 479, 482, 461, 462, 469, 474,
    76, 66, 182, 178, 179, 271, 268, 357, 282, 356, 37,
    449, 538, 492, 493, 435,
)

RECOMMENDED_UNICODE_CPS: Tuple[int, ...] = (
    128077, 128591, 10024, 128293, 128147, 127881, 128064, 10067, 12951, 9989, 10060, 128175,
)


def _strip_vs(text: str) -> str:
    return (text or "").replace("\ufe0f", "").replace("\ufe0e", "").strip()


QQ_SYS_FACES: Dict[int, Dict[str, Any]] = {}
for _id, _name, _pack, _plabel, _super, _note, _aliases in QQ_SYS_FACE_ROWS:
    QQ_SYS_FACES[_id] = {
        "id": _id,
        "name": _name,
        "pack": _pack,
        "pack_label": _plabel,
        "is_super": _super,
        "note": _note,
        "aliases": _aliases,
    }

QQ_UNICODE_EMOJIS: Dict[int, Dict[str, Any]] = {}
for _cp, _ch, _name, _note in QQ_UNICODE_ROWS:
    QQ_UNICODE_EMOJIS[_cp] = {
        "cp": _cp,
        "char": _ch,
        "name": _name,
        "note": _note,
    }

EMOJI_FALLBACKS: Dict[str, Dict[str, str]] = {}
FALLBACK_BY_CODEPOINT: Dict[int, Dict[str, str]] = {}
for _src, _target_id, _reason in EMOJI_FALLBACK_ROWS:
    _norm = _strip_vs(_src)
    _entry = {
        "source": _src,
        "norm": _norm,
        "target_id": _target_id,
        "reason": _reason,
    }
    EMOJI_FALLBACKS[_norm] = _entry
    if len(_norm) == 1:
        FALLBACK_BY_CODEPOINT[ord(_norm)] = _entry


# Name & alias index (lower-cased). Classic small-yellow-face IDs take priority
# over super duplicates (e.g. "微笑" -> 14, while "超级微笑" -> 452).
_NAME_INDEX: Dict[str, Tuple[str, int]] = {}
for _pack_prio in ("classic", "super", "hidden", "ip"):
    for _id in sorted(QQ_SYS_FACES):
        _info = QQ_SYS_FACES[_id]
        if _info["pack"] != _pack_prio:
            continue
        _key = _info["name"].lower()
        if _key and _key not in _NAME_INDEX:
            _NAME_INDEX[_key] = ("sys_face", _id)

for _pack_prio in ("super", "classic", "hidden", "ip"):
    for _id in sorted(QQ_SYS_FACES):
        _info = QQ_SYS_FACES[_id]
        if _info["pack"] != _pack_prio:
            continue
        for _alias in _info["aliases"]:
            _key = _alias.lower()
            if _key and _key not in _NAME_INDEX:
                _NAME_INDEX[_key] = ("sys_face", _id)

for _cp in sorted(QQ_UNICODE_EMOJIS):
    _info = QQ_UNICODE_EMOJIS[_cp]
    _key = (_info["name"] or "").lower()
    if _key and _key not in _NAME_INDEX:
        _NAME_INDEX[_key] = ("unicode", _cp)


def _build_sys_resolution(
    face_id: int,
    *,
    fallback_from: Optional[str] = None,
    fallback_note: Optional[str] = None,
) -> ReactionResolution:
    info = QQ_SYS_FACES[face_id]
    label = f"{info['name']}(#{face_id})" if info["name"] else f"#{face_id}"
    return ReactionResolution(
        emoji_id=str(face_id),
        label=label,
        name=info["name"],
        kind="sys_face",
        pack=info["pack_label"],
        note=info["note"],
        fallback_from=fallback_from,
        fallback_note=fallback_note,
    )


def _build_unicode_resolution(
    cp: int,
    *,
    fallback_from: Optional[str] = None,
    fallback_note: Optional[str] = None,
) -> ReactionResolution:
    info = QQ_UNICODE_EMOJIS[cp]
    label = f"{info['char']}({cp})"
    return ReactionResolution(
        emoji_id=str(cp),
        label=label,
        name=info["name"],
        kind="unicode",
        pack="Unicode Emoji",
        note=info["note"],
        fallback_from=fallback_from,
        fallback_note=fallback_note,
    )


def _resolve_target_id(target_id: str, *, fallback_from: str, fallback_note: str) -> ReactionResolution:
    val = int(target_id)
    if val in QQ_SYS_FACES:
        return _build_sys_resolution(val, fallback_from=fallback_from, fallback_note=fallback_note)
    if val in QQ_UNICODE_EMOJIS:
        return _build_unicode_resolution(val, fallback_from=fallback_from, fallback_note=fallback_note)
    raise RuntimeError(f"Invalid fallback target ID: {target_id}")


def _suggest_similar(query: str, limit: int = 5) -> List[str]:
    q = (query or "").strip().lstrip("/").lower()
    if not q:
        return []
    hits: List[str] = []
    for fid in sorted(QQ_SYS_FACES):
        info = QQ_SYS_FACES[fid]
        hay = " ".join([info["name"], info["note"], *info["aliases"]]).lower()
        if q in hay:
            hits.append(f"{fid} {info['name']}")
            if len(hits) >= limit:
                return hits
    for cp in sorted(QQ_UNICODE_EMOJIS):
        info = QQ_UNICODE_EMOJIS[cp]
        hay = " ".join([info["char"], info["name"], info["note"]]).lower()
        if q in hay:
            hits.append(f"{info['char']} {info['name']}({cp})")
            if len(hits) >= limit:
                return hits
    return hits


def resolve_reaction(raw: str, *, allow_raw_numeric: bool = False) -> ReactionResolution:
    s = (raw or "").strip()
    if not s:
        raise ValueError("表情参数不能为空；可运行 qqcli react --list 查看全部可贴表情")

    norm = _strip_vs(s)

    # 1. Exact semantic synonym downgrade (handles ZWJ sequences like 🤷‍♂️ / ❤️‍🔥 and single emojis like 🤣 / ❤️)
    if norm in EMOJI_FALLBACKS:
        fb = EMOJI_FALLBACKS[norm]
        return _resolve_target_id(fb["target_id"], fallback_from=s, fallback_note=fb["reason"])

    # 2. Pure ASCII numeric ID (QQ face ID or decimal Unicode codepoint)
    if s.isascii() and s.isdigit():
        val = int(s)
        if val < 0 or val > 0x10FFFF:
            raise ValueError(f"无效的表情 ID: {raw}")
        if val in QQ_SYS_FACES:
            return _build_sys_resolution(val)
        if val in QQ_UNICODE_EMOJIS:
            return _build_unicode_resolution(val)
        if val in FALLBACK_BY_CODEPOINT:
            fb = FALLBACK_BY_CODEPOINT[val]
            return _resolve_target_id(
                fb["target_id"],
                fallback_from=f"{fb['source']}({val})",
                fallback_note=fb["reason"],
            )
        if allow_raw_numeric and val >= 1:
            ch = chr(val) if val >= 0x2000 else ""
            label = f"{ch}({val})" if (ch and ch.isprintable()) else f"#{val}"
            return ReactionResolution(
                emoji_id=str(val),
                label=label,
                name="",
                kind="raw_numeric",
                pack="raw",
                note="原始数字ID(仅取消清理用)",
            )
        ch_hint = f" {chr(val)}" if (val >= 0x2000 and chr(val).isprintable()) else ""
        raise ValueError(
            f"不支持的表情 ID {raw}{ch_hint}（QQ 客户端贴表情无法渲染或不在可用白名单中，且无同义降挡；"
            f"请运行 qqcli react --list 查看全部可贴表情与注释）"
        )

    # 3. Single Unicode emoji character
    if len(norm) == 1 and ord(norm) > 127:
        cp = ord(norm)
        if cp in QQ_UNICODE_EMOJIS:
            return _build_unicode_resolution(cp)
        if cp in FALLBACK_BY_CODEPOINT:
            fb = FALLBACK_BY_CODEPOINT[cp]
            return _resolve_target_id(fb["target_id"], fallback_from=s, fallback_note=fb["reason"])
        raise ValueError(
            f"不支持的表情 {s}（Unicode 码点 {cp}，QQ 客户端贴表情无法渲染且无同义降挡；"
            f"请运行 qqcli react --list 查看可用对照表）"
        )

    # 4. Chinese name or alias lookup (e.g. 太好笑, /不是吧, 打call, 续火, +1, 西格玛)
    name_key = s.lstrip("/").strip().lower()
    if name_key in _NAME_INDEX:
        kind, ident = _NAME_INDEX[name_key]
        if kind == "sys_face":
            return _build_sys_resolution(ident)
        return _build_unicode_resolution(ident)

    # 5. Reject unsupported multi-codepoint emojis / unknown text with helpful hints
    suggestions = _suggest_similar(name_key)
    if suggestions:
        raise ValueError(
            f"不支持或未精确匹配到表情 {raw!r}；相近可用项：{' / '.join(suggestions)}"
            f"（运行 qqcli react --list -q {name_key} 查看完整列表）"
        )
    raise ValueError(
        f"不支持的表情参数 {raw!r}（QQ 贴表情仅支持白名单 Unicode emoji、QQ 系统/超级/隐藏表情 ID 或中文名，"
        f"同义新 emoji 会自动降挡，其余一律拒绝；请运行 qqcli react --list 查看对照表）"
    )


VALID_PACK_FILTERS = ("all", "recommended", "super", "classic", "hidden", "ip", "emoji", "fallback")


def _matches_query(query: str, *fields: str) -> bool:
    if not query:
        return True
    q = query.strip().lstrip("/").lower()
    if not q:
        return True
    return any(q in (f or "").lower() for f in fields)


def format_reaction_catalog(
    *,
    pack: str = "all",
    query: Optional[str] = None,
    as_json: bool = False,
) -> str:
    pack_norm = (pack or "all").strip().lower()
    if pack_norm not in VALID_PACK_FILTERS:
        raise ValueError(f"无效的 --pack 参数 {pack!r}，可选：{', '.join(VALID_PACK_FILTERS)}")
    q = (query or "").strip()

    sys_list: List[Dict[str, Any]] = []
    uni_list: List[Dict[str, Any]] = []
    fb_list: List[Dict[str, Any]] = []

    if pack_norm == "recommended":
        for fid in RECOMMENDED_SYS_IDS:
            info = QQ_SYS_FACES[fid]
            if _matches_query(q, str(fid), info["name"], info["pack_label"], info["note"], *info["aliases"]):
                sys_list.append(info)
        for cp in RECOMMENDED_UNICODE_CPS:
            info = QQ_UNICODE_EMOJIS[cp]
            if _matches_query(q, str(cp), info["char"], info["name"], info["note"]):
                uni_list.append(info)
    else:
        if pack_norm in ("all", "super", "classic", "hidden", "ip"):
            for fid in sorted(QQ_SYS_FACES):
                info = QQ_SYS_FACES[fid]
                if pack_norm != "all" and info["pack"] != pack_norm:
                    continue
                if _matches_query(q, str(fid), info["name"], info["pack_label"], info["note"], *info["aliases"]):
                    sys_list.append(info)
        if pack_norm in ("all", "emoji"):
            for cp in sorted(QQ_UNICODE_EMOJIS):
                info = QQ_UNICODE_EMOJIS[cp]
                if _matches_query(q, str(cp), info["char"], info["name"], info["note"]):
                    uni_list.append(info)
        if pack_norm in ("all", "fallback"):
            for src, target_id, reason in EMOJI_FALLBACK_ROWS:
                t_val = int(target_id)
                if t_val in QQ_SYS_FACES:
                    t_label = f"{QQ_SYS_FACES[t_val]['name']}(#{t_val})"
                elif t_val in QQ_UNICODE_EMOJIS:
                    t_label = f"{QQ_UNICODE_EMOJIS[t_val]['char']}{QQ_UNICODE_EMOJIS[t_val]['name']}({t_val})"
                else:
                    t_label = f"#{t_val}"
                if _matches_query(q, src, target_id, t_label, reason):
                    fb_list.append(
                        {
                            "source": src,
                            "target_id": target_id,
                            "target_label": t_label,
                            "reason": reason,
                        }
                    )

    if as_json:
        return json.dumps(
            {
                "pack": pack_norm,
                "query": q or None,
                "counts": {
                    "sys_faces": len(sys_list),
                    "unicode_emojis": len(uni_list),
                    "fallbacks": len(fb_list),
                },
                "sys_faces": [
                    {
                        "id": x["id"],
                        "name": x["name"],
                        "pack": x["pack"],
                        "pack_label": x["pack_label"],
                        "is_super": x["is_super"],
                        "note": x["note"],
                        "aliases": list(x["aliases"]),
                    }
                    for x in sys_list
                ],
                "unicode_emojis": uni_list,
                "fallbacks": fb_list,
            },
            ensure_ascii=False,
            indent=2,
        )

    out: List[str] = []
    header_parts = [f"QQ 群聊贴表情可用对照表（筛选: pack={pack_norm}"]
    if q:
        header_parts.append(f", query={q!r}")
    header_parts.append(
        f"；命中 系统/超级/隐藏={len(sys_list)}，Unicode={len(uni_list)}，同义自动降挡={len(fb_list)}）"
    )
    out.append("".join(header_parts))
    out.append("用法：qqcli react <消息ID> <ID|中文名|Emoji>  |  筛选：--pack recommended|super|classic|hidden|ip|emoji|fallback  -q <关键词>")

    if not sys_list and not uni_list and not fb_list:
        out.append("（未匹配到任何可用表情）")
        return "\n".join(out)

    section_defs = [
        ("super", "超级表情 / QQ黄脸超级（支持传数字ID或中文名）"),
        ("hidden", "隐藏表情（含面板隐藏与仅接口可调，支持传数字ID或中文名）"),
        ("classic", "小黄脸经典表情（支持传数字ID或中文名）"),
        ("ip", "IP / 角色超级表情与 MagicFace（汪汪/喜花妮/企鹅/噗噗星人/骰子猜拳）"),
    ]
    if pack_norm == "recommended":
        if sys_list:
            out.append("\n[常用推荐 · QQ 系统/超级/隐藏表情]")
            for x in sys_list:
                alias_s = f" | 别名:{'/'.join(x['aliases'])}" if x["aliases"] else ""
                note_s = f" — {x['note']}" if x["note"] else ""
                out.append(f"  {x['id']:>3}  {x['name']}  [{x['pack_label']}]{note_s}{alias_s}")
    else:
        for skey, stitle in section_defs:
            sub = [x for x in sys_list if x["pack"] == skey]
            if not sub:
                continue
            out.append(f"\n[{stitle} · {len(sub)}个]")
            for x in sub:
                alias_s = f" | 别名:{'/'.join(x['aliases'])}" if x["aliases"] else ""
                note_s = f" — {x['note']}" if x["note"] else ""
                tag = "★" if x["is_super"] else " "
                out.append(f"  {x['id']:>3}{tag} {x['name']}  [{x['pack_label']}]{note_s}{alias_s}")

    if uni_list:
        out.append(f"\n[已验证可渲染 Unicode Emoji · {len(uni_list)}个（支持直接传字符、码点或中文名）]")
        for u in uni_list:
            note_s = f" — {u['note']}" if u["note"] else ""
            out.append(f"  {u['char']}  {u['cp']:<6} {u['name']}{note_s}")

    if fb_list:
        out.append(f"\n[同义新 Emoji 自动降挡对照表 · {len(fb_list)}条（传入左侧自动转为右侧，其余未收录新 emoji 直接拒绝）]")
        for fb in fb_list:
            out.append(f"  {fb['source']}  ->  {fb['target_label']}  ({fb['reason']})")

    return "\n".join(out)
