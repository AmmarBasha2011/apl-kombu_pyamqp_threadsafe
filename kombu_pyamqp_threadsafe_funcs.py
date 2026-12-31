"""مولّد تلقائياً — مكتبة kombu_pyamqp_threadsafe لـ APL.

مكتبة kombu_pyamqp_threadsafe للغة APL.

كل الأسماء وُلّدت آلياً من معرّفات الحزمة الحقيقية kombu_pyamqp_threadsafe، وتُرجم كل اسم إلى مسار
Python كامل. كل عنصر يشير إلى كائن Python حقيقي في الحزمة.
"""

import re

KOMBU_PYAMQP_THREADSAFE_FUNCS = {
    "مكتبة_أضف_شاريد_امقب_ترانسبورت": "kombu_pyamqp_threadsafe.add_shared_amqp_transport",
    "مكتبة_برودوسير_اوتو_تشانيل_ريليس_برودوسير": "kombu_pyamqp_threadsafe.producer.AutoChannelReleaseProducer",
    "مكتبة_برودوسير_اوتو_تشانيل_ريليس_برودوسير_ريفيف": "kombu_pyamqp_threadsafe.producer.AutoChannelReleaseProducer.revive",
    "مكتبة_برودوسير_اوتو_تشانيل_ريليس_برودوسير_ريليس": "kombu_pyamqp_threadsafe.producer.AutoChannelReleaseProducer.release",
    "مكتبة_تسجيل_قفل": "kombu_pyamqp_threadsafe.LoggingLock",
    "مكتبة_تسجيل_قفل_اكوير": "kombu_pyamqp_threadsafe.LoggingLock.acquire",
    "مكتبة_تسجيل_قفل_ريليس": "kombu_pyamqp_threadsafe.LoggingLock.release",
    "مكتبة_تشانيل_كورديناتور": "kombu_pyamqp_threadsafe.ChannelCoordinator",
    "مكتبة_تشانيل_كورديناتور_بداية_تيردون": "kombu_pyamqp_threadsafe.ChannelCoordinator.begin_teardown",
    "مكتبة_تشانيل_كورديناتور_يكسيت_وبيراتيون": "kombu_pyamqp_threadsafe.ChannelCoordinator.exit_operation",
    "مكتبة_تشانيل_كورديناتور_ينتير_وبيراتيون": "kombu_pyamqp_threadsafe.ChannelCoordinator.enter_operation",
    "مكتبة_تشانيل_وبيراتيون": "kombu_pyamqp_threadsafe.ChannelOperation",
    "مكتبة_ثريد_ساف_تشانيل": "kombu_pyamqp_threadsafe.ThreadSafeChannel",
    "مكتبة_ثريد_ساف_تشانيل_أغلق": "kombu_pyamqp_threadsafe.ThreadSafeChannel.close",
    "مكتبة_ثريد_ساف_تشانيل_انتظار": "kombu_pyamqp_threadsafe.ThreadSafeChannel.wait",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_استهلك": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_consume",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_اك": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_ack",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_بوبليش": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_publish",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_جلب": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_get",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_ريجيكت": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_reject",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_ريكوفير": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_recover",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_ريكوفير_اسينك": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_recover_async",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_قوس": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_qos",
    "مكتبة_ثريد_ساف_تشانيل_باسيك_كانسيل": "kombu_pyamqp_threadsafe.ThreadSafeChannel.basic_cancel",
    "مكتبة_ثريد_ساف_تشانيل_بول": "kombu_pyamqp_threadsafe.ThreadSafeChannelPool",
    "مكتبة_ثريد_ساف_تشانيل_بول_اكوير": "kombu_pyamqp_threadsafe.ThreadSafeChannelPool.acquire",
    "مكتبة_ثريد_ساف_تشانيل_بول_بريبار": "kombu_pyamqp_threadsafe.ThreadSafeChannelPool.prepare",
    "مكتبة_ثريد_ساف_تشانيل_بول_ريبلاك": "kombu_pyamqp_threadsafe.ThreadSafeChannelPool.replace",
    "مكتبة_ثريد_ساف_تشانيل_بول_ريليس": "kombu_pyamqp_threadsafe.ThreadSafeChannelPool.release",
    "مكتبة_ثريد_ساف_تشانيل_بول_سيتوب": "kombu_pyamqp_threadsafe.ThreadSafeChannelPool.setup",
    "مكتبة_ثريد_ساف_تشانيل_بول_فورك_أغلق_كل": "kombu_pyamqp_threadsafe.ThreadSafeChannelPool.force_close_all",
    "مكتبة_ثريد_ساف_تشانيل_تشانج_ونير": "kombu_pyamqp_threadsafe.ThreadSafeChannel.change_owner",
    "مكتبة_ثريد_ساف_تشانيل_تكس_رولباك": "kombu_pyamqp_threadsafe.ThreadSafeChannel.tx_rollback",
    "مكتبة_ثريد_ساف_تشانيل_تكس_سيليكت": "kombu_pyamqp_threadsafe.ThreadSafeChannel.tx_select",
    "مكتبة_ثريد_ساف_تشانيل_تكس_كوميت": "kombu_pyamqp_threadsafe.ThreadSafeChannel.tx_commit",
    "مكتبة_ثريد_ساف_تشانيل_ريليس": "kombu_pyamqp_threadsafe.ThreadSafeChannel.release",
    "مكتبة_ثريد_ساف_تشانيل_فلو": "kombu_pyamqp_threadsafe.ThreadSafeChannel.flow",
    "مكتبة_ثريد_ساف_تشانيل_فورك_أغلق": "kombu_pyamqp_threadsafe.ThreadSafeChannel.force_close",
    "مكتبة_ثريد_ساف_تشانيل_كوليكت": "kombu_pyamqp_threadsafe.ThreadSafeChannel.collect",
    "مكتبة_ثريد_ساف_تشانيل_كونفيرم_سيليكت": "kombu_pyamqp_threadsafe.ThreadSafeChannel.confirm_select",
    "مكتبة_ثريد_ساف_تشانيل_كويوي_احذف": "kombu_pyamqp_threadsafe.ThreadSafeChannel.queue_delete",
    "مكتبة_ثريد_ساف_تشانيل_كويوي_بورج": "kombu_pyamqp_threadsafe.ThreadSafeChannel.queue_purge",
    "مكتبة_ثريد_ساف_تشانيل_كويوي_بيند": "kombu_pyamqp_threadsafe.ThreadSafeChannel.queue_bind",
    "مكتبة_ثريد_ساف_تشانيل_كويوي_ديكلار": "kombu_pyamqp_threadsafe.ThreadSafeChannel.queue_declare",
    "مكتبة_ثريد_ساف_تشانيل_كويوي_ونبيند": "kombu_pyamqp_threadsafe.ThreadSafeChannel.queue_unbind",
    "مكتبة_ثريد_ساف_تشانيل_هل_وسابل": "kombu_pyamqp_threadsafe.ThreadSafeChannel.is_usable",
    "مكتبة_ثريد_ساف_تشانيل_يكستشانج_احذف": "kombu_pyamqp_threadsafe.ThreadSafeChannel.exchange_delete",
    "مكتبة_ثريد_ساف_تشانيل_يكستشانج_بيند": "kombu_pyamqp_threadsafe.ThreadSafeChannel.exchange_bind",
    "مكتبة_ثريد_ساف_تشانيل_يكستشانج_ديكلار": "kombu_pyamqp_threadsafe.ThreadSafeChannel.exchange_declare",
    "مكتبة_ثريد_ساف_تشانيل_يكستشانج_ونبيند": "kombu_pyamqp_threadsafe.ThreadSafeChannel.exchange_unbind",
    "مكتبة_ثريد_ساف_كونيكتيون": "kombu_pyamqp_threadsafe.ThreadSafeConnection",
    "مكتبة_ثريد_ساف_كونيكتيون_أغلق": "kombu_pyamqp_threadsafe.ThreadSafeConnection.close",
    "مكتبة_ثريد_ساف_كونيكتيون_بلوكينج_اقرأ": "kombu_pyamqp_threadsafe.ThreadSafeConnection.blocking_read",
    "مكتبة_ثريد_ساف_كونيكتيون_تشانيل": "kombu_pyamqp_threadsafe.ThreadSafeConnection.channel",
    "مكتبة_ثريد_ساف_كونيكتيون_درين_يفينتس": "kombu_pyamqp_threadsafe.ThreadSafeConnection.drain_events",
    "مكتبة_ثريد_ساف_كونيكتيون_عند_ينباوند_ميثود": "kombu_pyamqp_threadsafe.ThreadSafeConnection.on_inbound_method",
    "مكتبة_ثريد_ساف_كونيكتيون_كوليكت": "kombu_pyamqp_threadsafe.ThreadSafeConnection.collect",
    "مكتبة_ثريد_ساف_كونيكتيون_كونيكت": "kombu_pyamqp_threadsafe.ThreadSafeConnection.connect",
    "مكتبة_ثريد_ساف_كونيكتيون_مارك_فور_تيردون": "kombu_pyamqp_threadsafe.ThreadSafeConnection.mark_for_teardown",
    "مكتبة_درين_جوارد": "kombu_pyamqp_threadsafe.DrainGuard",
    "مكتبة_درين_جوارد_انتظار_درين_فينيشيد": "kombu_pyamqp_threadsafe.DrainGuard.wait_drain_finished",
    "مكتبة_درين_جوارد_بدء_درين": "kombu_pyamqp_threadsafe.DrainGuard.start_drain",
    "مكتبة_درين_جوارد_فينيش_درين": "kombu_pyamqp_threadsafe.DrainGuard.finish_drain",
    "مكتبة_درين_جوارد_هل_درين_اكتيف": "kombu_pyamqp_threadsafe.DrainGuard.is_drain_active",
    "مكتبة_درينير_كونيكتيون_درينير": "kombu_pyamqp_threadsafe.drainer.ConnectionDrainer",
    "مكتبة_درينير_كونيكتيون_درينير_إيقاف": "kombu_pyamqp_threadsafe.drainer.ConnectionDrainer.stop",
    "مكتبة_درينير_كونيكتيون_درينير_انتظار_اكتيفيتي": "kombu_pyamqp_threadsafe.drainer.ConnectionDrainer.wait_activity",
    "مكتبة_درينير_كونيكتيون_درينير_بدء": "kombu_pyamqp_threadsafe.drainer.ConnectionDrainer.start",
    "مكتبة_درينير_كونيكتيون_درينير_ونس_كورينت_ثريد": "kombu_pyamqp_threadsafe.drainer.ConnectionDrainer.owns_current_thread",
    "مكتبة_درينير_كونيكتيون_كلوسيد_ينتينتيونالي": "kombu_pyamqp_threadsafe.drainer.ConnectionClosedIntentionally",
    "مكتبة_سيمبل_سيمبل_أساس": "kombu_pyamqp_threadsafe.simple.SimpleBase",
    "مكتبة_سيمبل_سيمبل_أساس_جلب": "kombu_pyamqp_threadsafe.simple.SimpleBase.get",
    "مكتبة_سيمبل_سيمبل_بوفير": "kombu_pyamqp_threadsafe.simple.SimpleBuffer",
    "مكتبة_سيمبل_سيمبل_كويوي": "kombu_pyamqp_threadsafe.simple.SimpleQueue",
    "مكتبة_شاريد_بيامقب_SSL_ترانسبورت": "kombu_pyamqp_threadsafe.SharedPyamqpSSLTransport",
    "مكتبة_شاريد_بيامقب_ترانسبورت": "kombu_pyamqp_threadsafe.SharedPyamqpTransport",
    "مكتبة_كومبو_كونيكتيون": "kombu_pyamqp_threadsafe.KombuConnection",
    "مكتبة_كومبو_كونيكتيون_برودوسير": "kombu_pyamqp_threadsafe.KombuConnection.Producer",
    "مكتبة_كومبو_كونيكتيون_تشانيل": "kombu_pyamqp_threadsafe.KombuConnection.channel",
    "مكتبة_كومبو_كونيكتيون_تشانيل_بول": "kombu_pyamqp_threadsafe.KombuConnection.ChannelPool",
    "مكتبة_كومبو_كونيكتيون_جلب_ترانسبورت_كلس": "kombu_pyamqp_threadsafe.KombuConnection.get_transport_cls",
    "مكتبة_كومبو_كونيكتيون_ريفيف": "kombu_pyamqp_threadsafe.KombuConnection.revive",
    "مكتبة_كومبو_كونيكتيون_سيمبل_بوفير": "kombu_pyamqp_threadsafe.KombuConnection.SimpleBuffer",
    "مكتبة_كومبو_كونيكتيون_سيمبل_كويوي": "kombu_pyamqp_threadsafe.KombuConnection.SimpleQueue",
    "مكتبة_كومبو_كونيكتيون_فروم_كومبو_كونيكتيون": "kombu_pyamqp_threadsafe.KombuConnection.from_kombu_connection",
    "مكتبة_كومبو_كونيكتيون_كوليكت": "kombu_pyamqp_threadsafe.KombuConnection.collect",
    "مكتبة_كومبو_كونيكتيون_ينسور": "kombu_pyamqp_threadsafe.KombuConnection.ensure",
    "مكتبة_مونكيباتش_بيامقب_ترانسبورت": "kombu_pyamqp_threadsafe.monkeypatch_pyamqp_transport",
}

KOMBU_PYAMQP_THREADSAFE_CONSTS = {
    "مكتبة_DEBUG": "kombu_pyamqp_threadsafe.DEBUG",
    "مكتبة_تشانيل_تيردون_WAIT_S": "kombu_pyamqp_threadsafe.CHANNEL_TEARDOWN_WAIT_S",
    "مكتبة_ثريد_ساف_كونيكتيون_كونيكتيون_تشانيل_ID": "kombu_pyamqp_threadsafe.ThreadSafeConnection.CONNECTION_CHANNEL_ID",
    "مكتبة_درينير_افتراضي_POLL_TICK_S": "kombu_pyamqp_threadsafe.drainer._DEFAULT_POLL_TICK_S",
    "مكتبة_درينير_افتراضي_READ_مهلة_S": "kombu_pyamqp_threadsafe.drainer._DEFAULT_READ_TIMEOUT_S",
    "مكتبة_درينير_افتراضي_WRITE_مهلة_FLOOR_S": "kombu_pyamqp_threadsafe.drainer._DEFAULT_WRITE_TIMEOUT_FLOOR_S",
    "مكتبة_درينير_افتراضي_WRITE_مهلة_سيلينج_S": "kombu_pyamqp_threadsafe.drainer._DEFAULT_WRITE_TIMEOUT_CEILING_S",
    "مكتبة_درينير_ديديكاتيد_درينير_خيار": "kombu_pyamqp_threadsafe.drainer.DEDICATED_DRAINER_OPTION",
    "مكتبة_درينير_هيرتبيت_TICK_RATE": "kombu_pyamqp_threadsafe.drainer._HEARTBEAT_TICK_RATE",
    "مكتبة_ديديكاتيد_درينير_خيار": "kombu_pyamqp_threadsafe.DEDICATED_DRAINER_OPTION",
}

IMPORT_MODULES = ['kombu_pyamqp_threadsafe', 'kombu_pyamqp_threadsafe.drainer', 'kombu_pyamqp_threadsafe.producer', 'kombu_pyamqp_threadsafe.simple']
IMPORT_CHECK = r"(?<![\w.])(?:kombu_pyamqp_threadsafe)\."
IMPORT_STATEMENT = "import " + ", ".join(IMPORT_MODULES)

KOMBU_PYAMQP_THREADSAFE_HELP = [
    "# kombu_pyamqp_threadsafe - مكتبة kombu_pyamqp_threadsafe للغة APL",
]

_KOMBU_PYAMQP_THREADSAFE_TOKEN = re.compile(
    r"(?P<dot>\.)?"
    r"(?P<word>(?!\d)[\w\u064B-\u065F\u0670]+)"
    r"(?P<open>\s*\()?"
)

USER_NAMES = set()


def _kombu_pyamqp_threadsafe_replace(match):
    dot = match.group("dot")
    word = match.group("word")
    open_paren = match.group("open")
    if word in USER_NAMES:
        return match.group(0)
    if dot:
        return match.group(0)
    if word in KOMBU_PYAMQP_THREADSAFE_CONSTS:
        return KOMBU_PYAMQP_THREADSAFE_CONSTS[word]
    if word in KOMBU_PYAMQP_THREADSAFE_FUNCS:
        return KOMBU_PYAMQP_THREADSAFE_FUNCS[word] + (open_paren or "")
    return match.group(0)


def KOMBU_PYAMQP_THREADSAFE_SUBSTITUTE(text):
    """يترجم كلمات المكتبة في نص واحد ويُرجع المترجم."""
    if not text:
        return text
    return _KOMBU_PYAMQP_THREADSAFE_TOKEN.sub(_kombu_pyamqp_threadsafe_replace, text)
