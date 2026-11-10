# A Kafka broker small enough to keep in your head

Flux is a single-node event streaming broker in Go that speaks the Kafka wire protocol. It keeps records in a segmented log, serves long-polling fetches, and runs the classic consumer-group protocol with generation fencing and committed offsets. Real Kafka clients connect to it when they stay inside the advertised API versions.

I wrote it because a Kafka cluster is often more infrastructure than the job needs. A test suite that wants an ordered log, or a small service that wants durable pub/sub on one box, ends up with a container image, a controller quorum and a replication factor to reason about. Flux is one process, one data directory and one plaintext listener, and it costs 12,655 lines of Go, 2,922 of them tests.

## The storage layer

A topic partition is a directory of segments. Each segment is a log file plus a sparse offset index that uses Kafka's own 8-byte entry layout, so the on-disk shape is one a Kafka engineer already recognises. Segments are addressed with 32-bit positions and 32-bit relative offsets, which caps a segment at 2 GiB and is why `--segment-mb` above 2 GiB is rejected at startup. The default roll threshold is 64 MiB.

Appends land in the active segment and the index gets a sparse entry at the configured interval. The interesting part is recovery: on open, the broker scans the tail of each segment and truncates a partial or corrupt record rather than refusing to start. A crash never leaves an unreadable log. Durability and consistency are separate guarantees, and I made that explicit with three fsync modes.

| `--fsync` | Append acknowledged after | Data at risk on host crash | Offset commits fsynced |
| --- | --- | --- | --- |
| `never` | page cache write | everything since the last OS flush | no |
| `interval` | page cache write, background sync every 100 ms | up to one interval | no |
| `always` | segment and index fsync | no acknowledged record | yes |

Committed offsets live in `__flux/offsets.log`. Compaction writes a snapshot and renames it, so a crash during compaction leaves either the old journal or the new snapshot and never a mix of both.

## The protocol subset

Flux accepts a fixed table of API keys and versions and nothing else. Produce takes Kafka v2 record batches only, magic byte 2, uncompressed: gzip, snappy, lz4 and zstd come back as `UNSUPPORTED_COMPRESSION` instead of being silently mishandled. Flexible encoding exists for ApiVersions v3 only, because that is the one handshake every modern client makes first; every other API uses classic encoding and classic versions. A request outside the table closes the connection without a Kafka error response, and the limits page says so plainly, because a client that gets its socket dropped learns more from the README than from a timeout.

Consumer groups are the classic eager protocol, JoinGroup v0 to v2 and SyncGroup v0 to v1. The broker does not compute assignments. It elects the lexicographically first member as leader and relays the assignment bytes the leader sends back. That keeps the assignment algorithms where they belong, in the client, and it is why the bundled client ships range and sticky assignors while another client must supply its own.

## Measured on one machine

The benchmark harness starts a broker in-process, connects over loopback TCP, and verifies the stored record count with ListOffsets before it reports a rate. On a Ryzen 7 7435HS with an NVMe disk and XFS, `acks=1`, `fsync=never`:

| Case | rec/s | MiB/s |
| --- | ---: | ---: |
| 1 KiB values, batch 100, 1 partition | 325,866 | 318.2 |
| 100 B values, batch 100, 1 partition | 1,388,882 | 132.5 |
| 1 KiB values, batch 100, 8 partitions | 332,887 | 325.1 |
| 1 KiB values, batch 100, `fsync=always` | 29,083 | 28.4 |

The fsync row costs about an order of magnitude, which is the honest price of a synchronous disk write per batch of 100 records. Interoperability is checked against kcat 1.7.1 and against franz-go in the test suite, because a protocol implementation that only talks to itself proves nothing.

## What it does not do

No replication, leader election, controller quorum or rack awareness. One node, one data directory, one listener, and two brokers pointed at the same files will corrupt them.

No TLS, SASL, ACLs or quotas. Any client that reaches the port can create topics, write records and commit offsets.

No transactions, no exactly-once, no control batches. Idempotent producer state is per partition and in memory, so duplicate detection holds for the life of one process and not across a restart.

No log compaction, no DeleteTopics, no partition expansion, no metrics endpoint. Group membership lives in memory: a restart loses every group and every in-flight rebalance, while committed offsets survive and clients rejoin from them. Retention runs on sealed segments only, so an oversized active segment is never deleted.

These are properties of the design, not a backlog, and they are written down in `docs/limits.md` so nobody finds them in production.

## What I took from building it

Recovery is the part of a log that people skip. Truncating a corrupt tail correctly, and testing it with a fuzz target that writes garbage at every offset, is what turns a file format into a storage engine.

The second lesson is that a protocol subset is a contract. Saying exactly which API versions are served, and closing the connection for anything else, is more useful than accepting a request and answering it wrongly. Every unsupported feature in Flux returns a named error or drops the connection at a documented boundary. Nothing pretends to work.

---

# وسيط Kafka صغير بما يكفي لتحمله في رأسك

Flux وسيط بث أحداث أحادي العقدة مكتوب بـ Go ويتحدث بروتوكول Kafka السلكي. يحفظ السجلات في سجل مقسّم إلى مقاطع، ويخدم الجلب الطويل الانتظار، ويشغّل بروتوكول مجموعات المستهلكين الكلاسيكي مع حجز الأجيال والإزاحات الملتزم بها. وتتصل به عملاء Kafka الحقيقيون ما داموا داخل إصدارات الواجهة المعلنة.

كتبته لأن عنقود Kafka كثيرًا ما يكون بنية تحتية أكبر من الحاجة. فحزمة اختبارات تريد سجلًا مرتبًا، أو خدمة صغيرة تريد نشرًا واشتراكًا متينًا على جهاز واحد، تنتهي بحاوية وعنقود تحكم ومعامل تكرار لتفكر فيه. أما Flux فمعالجة واحدة ومجلد بيانات واحد ومستمع نصي واحد، بكلفة 12655 سطر Go منها 2922 سطر اختبارات.

## طبقة التخزين

كل قسم موضوع مجلد من المقاطع. وكل مقطع ملف سجل مع فهرس إزاحات متفرق يستخدم تخطيط Kafka نفسه ذا الثمانية بايتات، فالشكل على القرص مألوف لمهندس Kafka. وتُعنون المقاطع بمواضع 32 بتة وإزاحات نسبية 32 بتة، وهذا يحدّ المقطع عند 2 غيغابايت، ولهذا يُرفض `--segment-mb` فوق 2 غيغابايت عند الإقلاع. وحد التدوير الافتراضي 64 ميغابايت.

تهبط الإضافات في المقطع النشط ويأخذ الفهرس مدخلًا متفرقًا عند الفاصل المضبوط. والمهم هو الاستعادة: عند الفتح يمسح الوسيط ذيل كل مقطع ويقتطع أي سجل ناقص أو تالف بدل أن يرفض الإقلاع. فلا يترك الانهيار سجلًا غير مقروء. والمتانة والاتساق ضمانان منفصلان، وقد صرّحت بذلك بثلاثة أنماط fsync.

| `--fsync` | الإقرار بعد | البيانات المعرضة عند انهيار المضيف | إلتزام الإزاحات |
| --- | --- | --- | --- |
| `never` | كتابة في ذاكرة الصفحات | كل ما بعد آخر تفريغ للنظام | لا |
| `interval` | كتابة في ذاكرة الصفحات، ومزامنة خلفية كل 100 مللي | ما يعادل فاصلًا واحدًا | لا |
| `always` | fsync للمقطع والفهرس | لا سجل مُقرّ به | نعم |

الإزاحات الملتزم بها في `__flux/offsets.log`. والضغط يكتب لقطة ويعيد تسميتها، فانهيار أثناء الضغط يترك السجل القديم أو اللقطة الجديدة، ولا يخلط بينهما أبدًا.

## مجموعة البروتوكول

يقبل Flux جدولًا ثابتًا من مفاتيح الواجهة وإصداراتها ولا شيء غيره. وProduce يقبل دفعات سجلات Kafka من الإصدار 2 فقط، بايت سحري 2، غير مضغوطة: وgzip وsnappy وlz4 وzstd تعود بـ`UNSUPPORTED_COMPRESSION` بدل أن تُعالج خطأً في صمت. والترميز المرن موجود في ApiVersions v3 وحده، لأنه المصافحة الأولى لكل عميل حديث؛ وكل واجهة أخرى تستخدم الترميز الكلاسيكي وإصداراته. وطلب خارج الجدول يغلق الاتصال دون رد خطأ من Kafka، وتقول صفحة الحدود ذلك صراحة، لأن العميل الذي يُقطع مقبسه يتعلم من الملف أكثر مما يتعلم من مهلة.

ومجموعات المستهلكين هي البروتوكول الكلاسيكي المتحمس، JoinGroup من 0 إلى 2 وSyncGroup من 0 إلى 1. والوسيط لا يحسب التوزيعات، بل ينتخب أول عضو أبجديًا قائدًا ويمرر بايتات التوزيع التي يرسلها القائد. وهذا يبقي خوارزميات التوزيع حيث تنتمي، في العميل، ولهذا يشحن العميل المرفق موزّعي range وsticky بينما يجب على عميل آخر أن يأتي بموزّعه.

## مقاييس على جهاز واحد

تشغّل أداة القياس وسيطًا داخل العملية نفسها وتتصل عبر واجهة الاسترجاع المحلية، وتتحقق من عدد السجلات المخزنة بـListOffsets قبل أن تعلن أي معدل. على Ryzen 7 7435HS بقرص NVMe ونظام XFS، وبـ`acks=1` و`fsync=never`:

| الحالة | سجل/ثانية | ميغابايت/ثانية |
| --- | ---: | ---: |
| قيم 1 كيبي، دفعة 100، قسم واحد | 325,866 | 318.2 |
| قيم 100 بايت، دفعة 100، قسم واحد | 1,388,882 | 132.5 |
| قيم 1 كيبي، دفعة 100، ثمانية أقسام | 332,887 | 325.1 |
| قيم 1 كيبي، دفعة 100، `fsync=always` | 29,083 | 28.4 |

وسطر fsync يكلف نحو مرتبة كاملة، وهذا هو الثمن الصادق لكتابة قرص متزامنة لكل دفعة من مائة سجل. والتوافق يُفحص مع kcat 1.7.1 ومع franz-go في حزمة الاختبارات، لأن تنفيذ بروتوكول لا يتحدث إلا مع نفسه لا يثبت شيئًا.

## ما لا يفعله

لا تكرار ولا انتخاب قائد ولا عنقود تحكم ولا وعي بالرفوف. عقدة واحدة ومجلد بيانات واحد ومستمع واحد، ووسيطان على الملفات نفسها يفسدانها.

لا TLS ولا SASL ولا قوائم وصول ولا حصص. أي عميل يصل إلى المنفذ يستطيع إنشاء المواضيع وكتابة السجلات والتزام الإزاحات.

لا معاملات ولا مرة واحدة بالضبط ولا دفعات تحكم. وحالة المنتج عديم التكرار لكل قسم وفي الذاكرة، فيصمد كشف التكرار لعمر العملية الواحدة لا عبر إعادة التشغيل.

ولا ضغط للسجل ولا حذف مواضيع ولا توسيع أقسام ولا نقطة مقاييس. وعضوية المجموعات في الذاكرة: إعادة التشغيل تفقد كل مجموعة وكل إعادة موازنة جارية، بينما تبقى الإزاحات الملتزم بها ويعود العملاء منها. والسياسة الزمنية أو الحجمية تعمل على المقاطع المغلقة فقط، فالمقطع النشط الزائد لا يُحذف أبدًا.

هذه خصائص في التصميم لا قائمة مهام، ومكتوبة في `docs/limits.md` كي لا يكتشفها أحد في الإنتاج.

## ما أخذته من بنائه

الاستعادة هي الجزء الذي يتخطاه الناس في أي سجل. واقتطاع ذيل تالف بشكل صحيح، واختباره بهدف تشويش يكتب بيانات عشوائية عند كل إزاحة، هو ما يحوّل صيغة ملف إلى محرك تخزين.

والدرس الثاني أن مجموعة البروتوكول عقد. وتحديد الإصدارات المخدومة بدقة، وإغلاق الاتصال لأي شيء آخر، أنفع من قبول طلب والرد عليه خطأً. وكل ميزة غير مدعومة في Flux تعيد خطأً مسمى أو تقطع الاتصال عند حد موثق. ولا شيء يتظاهر بالعمل.
