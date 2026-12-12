<div dir="rtl" align="right">

<p align="center"><img src="assets/brand/product.svg" alt="Flux" width="64" height="64"></p>

# Flux

**العربية** | [English](README.md)

Flux وسيط بثّ أحداث تجريبي بعقدة واحدة، مكتوب بلغة Go، ويتحدّث بروتوكول Kafka
السلكي. يخزّن السجلات في سجل مقسّم آمن من الأعطال، ويخدم طلبات الجلب بالاستعلام
الطويل، وينفّذ بروتوكول مجموعات المستهلكين الكلاسيكي: الانضمام والمزامنة ونبض
الحياة والمغادرة وعزل الأجيال والإزاحات المثبّتة. تتصل به عملاء Kafka الحالية ما
دامت ضمن إصدارات الواجهة المعلنة.

بُني Flux للتطوير المحلي وخطوط CI وتدفقات الأحداث المضمّنة التي لا تحتاج إلى
عنقود Kafka كامل. وهو ليس بديلًا مباشرًا عن Apache Kafka: عقدة واحدة، بلا نسخ
متماثل، بلا معاملات، وبلا ضغط.

يتطلب Go بإصدار 1.26 أو أحدث و`make`. يستخدم البدء السريع
[kcat](https://github.com/edenhill/kcat) عبر Docker، وأي عميل Kafka يلتزم
بالواجهات المدعومة يستطيع الاتصال بالطريقة نفسها.

## التثبيت

من المصدر:

```sh
git clone https://github.com/Sifr-Dev/Flux.git
cd Flux
make build
```

يكتب البناء `bin/flux` و`bin/fluxbench`.

## الإصدارات

الإصدار الحالي هو 1.0.0. تُرفَق الأرشيفات الثابتة لمنصّات linux amd64/arm64
وdarwin amd64/arm64 وwindows amd64، مع ملف `SHA256SUMS`، بـ
[إصدار GitHub](https://github.com/Sifr-Dev/Flux/releases/tag/v1.0.0).
ويطبع `flux version` العبارة `flux 1.0.0`. راجع
[سجل التغييرات](CHANGELOG.md).

## البدء السريع

شغّل الوسيط:

```sh
./bin/flux broker --listen 127.0.0.1:9092 --data-dir ./flux-data
```

في صدفة ثانية، أنشئ موضوعًا وأنتج ثلاثة سجلات JSON باستخدام kcat. لا يطبع kcat
شيئًا عندما تُقرّ كل السجلات.

```sh
./bin/flux topic create --topic events --partitions 3

printf '{"event":"created","id":1}\n{"event":"updated","id":2}\n{"event":"deleted","id":3}\n' \
  | docker run --rm -i --network host edenhill/kcat:1.7.1 \
      -b 127.0.0.1:9092 -t events -P -p 0
```

استهلكها من البداية:

```sh
docker run --rm --network host edenhill/kcat:1.7.1 \
  -b 127.0.0.1:9092 -t events -C -p 0 -o beginning -e -u
```

```text
{"event":"created","id":1}
{"event":"updated","id":2}
{"event":"deleted","id":3}
% Reached end of topic events [0] at offset 3: exiting
```

حفظ الوسيط السجلات وبلغت أحدث إزاحة في القسم الأول ثلاثة:

```sh
./bin/flux topic describe --topic events
```

```text
topic events
partition  leader  earliest  latest  lag
0          1       0        3     3
1          1       0        0     0
2          1       0        0     0
```

ويستطيع kcat نفسه الانضمام إلى مجموعة مستهلكين وتثبيت إزاحاته:

```sh
timeout 45 docker run --rm --network host edenhill/kcat:1.7.1 \
  -b 127.0.0.1:9092 -G workers -o beginning -e -u events
```

```text
% Waiting for group rebalance
% Group workers rebalanced (memberid rdkafka-1796185360956611991-1): assigned: events [0], events [1], events [2]
% Reached end of topic events [1] at offset 0
% Reached end of topic events [2] at offset 0
{"event":"created","id":1}
{"event":"updated","id":2}
{"event":"deleted","id":3}
% Reached end of topic events [0] at offset 3: exiting
% Group workers rebalanced (memberid rdkafka-1796185360956611991-1): revoked: events [0], events [1], events [2]
```

```sh
./bin/flux groups offsets --group workers
```

```text
events	0	3
```

وللأمر `flux` أيضًا أوامر أصلية هي `produce` و`consume` و`topic` و`groups`.
تستخدم البروتوكول السلكي نفسه، وتكون مفيدة عندما يصعب تشغيل حاوية ثانية.

## مجموعة واجهات API المدعومة

يعلن `ApiVersions` هذه المفاتيح والنطاقات بالضبط:

| API | المفتاح | الإصدارات | السلوك |
| --- | --- | --- | --- |
| Produce | 0 | 0-3 | دفعات سجلات Kafka v2، بلا ضغط، acks 0/1/-1، وتتبّع تسلسل idempotent |
| Fetch | 1 | 0-4 | استعلام طويل، حد بايتات لكل قسم، دفعات كاملة |
| ListOffsets | 2 | 0-2 | الأقدم والأحدث والبحث بالطابع الزمني |
| Metadata | 3 | 0-4 | وسيط واحد، وإنشاء تلقائي اختياري للموضوعات |
| OffsetCommit | 8 | 0-2 | عزل بالجيل والعضو |
| OffsetFetch | 9 | 0-1 | الإزاحات المثبّتة والبيانات الوصفية |
| FindCoordinator | 10 | 0-1 | منسّق المجموعة فقط |
| JoinGroup | 11 | 0-2 | بروتوكول مجموعات المستهلكين الكلاسيكي (eager) |
| Heartbeat | 12 | 0-1 | تحديث الجلسة وعزل الأجيال |
| LeaveGroup | 13 | 0-1 | مغادرة صريحة |
| SyncGroup | 14 | 0-1 | يمرّر التعيين الذي يحسبه القائد |
| DescribeGroups | 15 | 0-1 | الحالة والبروتوكول والأعضاء |
| ListGroups | 16 | 0-1 | معرّفات المجموعات ونوع البروتوكول |
| ApiVersions | 18 | 0-3 | مصافحة v3 المرنة |
| CreateTopics | 19 | 0-2 | إنشاء موضوع صريح |
| InitProducerId | 22 | 0 | منتجون idempotent، بلا معاملات |

أي مفتاح واجهة خارج هذا الجدول، أو إصدار خارج نطاقه المعلن، يؤدي إلى إغلاق
الاتصال دون رد خطأ من Kafka. ويُستثنى `ApiVersions`: الإصدار غير المدعوم يتلقى
جسم v0 يحمل الخطأ `UNSUPPORTED_VERSION` ويعرض نطاقات الإصدارات المدعومة.

## ما لا ينفّذه Flux

- النسخ المتماثل وانتخاب القائد وعضوية العنقود والبيانات الوصفية متعددة الوسطاء.
- المعاملات ودلالات مرة واحدة بالضبط والدفعات التحكّمية.
- الضغط gzip وsnappy وlz4 وzstd، إذ تُرفض دفعاتها.
- TLS وSASL وقوائم التحكّم والحصص. والمستمع TCP نصّي غير مشفّر.
- الترميز المرن عدا ApiVersions v3. بقية الواجهات بترميز كلاسيكي.
- DeleteTopics وDescribeConfigs وAlterConfigs وDeleteGroups وOffsetDelete
  وDescribeCluster وDescribeLogDirs وبقية واجهات الإدارة.
- تعيين cooperative-sticky والعضوية الثابتة. يمرّر الوسيط التعيينات، ومُعيّنات
  العميل هما `range` و`sticky`.
- ضغط السجل والتخزين متعدد الطبقات والمنافذ المتعددة.

## التوثيق

- [البنية](docs/architecture.md): صيغة المقاطع والاستعادة ومعالجة الطلبات وتنسيق
  المجموعات.
- [التحقّق](docs/verification.md): ما تغطّيه مجموعات الاختبار وكيف يُجرَّب الوسيط
  بعملاء مستقلين.
- [قياسات الأداء](docs/benchmarks.md): الإنتاجية وزمن الاستجابة المقاسان على جهاز
  Linux واحد.
- [الحدود](docs/limits.md): الحدود التشغيلية وحدود البروتوكول.
- [التوثيق بالعربية](docs/ar/): الوثائق العميقة بالعربية.
- [سجل التغييرات](CHANGELOG.md): ملاحظات إصدار 1.0.0.

## الاختبار

```sh
make test
make race
make vet
make fmt-check
```

تشمل اختبارات الوسيط اختبارات على مستوى البروتوكول السلكي الخام، واختبارات
تشغيل بيني مع franz-go. وfranz-go اعتمادية للاختبار فقط، لا يستوردها الوسيط ولا
العميل ولا سطر الأوامر. راجع [التحقّق](docs/verification.md) للقائمة الكاملة.

<p align="center"><picture><source media="(prefers-color-scheme: light)" srcset="assets/brand/lockup-horizontal-light.svg"><img src="assets/brand/lockup-horizontal-dark.svg" alt="Sifr" width="240"></picture><br><sub><a href="https://sifr.is-a.dev/p/flux/">Flux</a> · part of <a href="https://sifr.is-a.dev">Sifr</a> · <a href="assets/brand/README.md">Brand assets</a></sub></p>

## الترخيص

MIT. راجع [LICENSE](LICENSE).

</div>
