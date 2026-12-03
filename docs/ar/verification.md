<div dir="rtl" align="right">

# التحقّق

[English](../verification.md) | **العربية**

يُتحقَّق من Flux على ثلاثة مستويات: اختبارات وحدة للسجل وطبقتَي السجلات
والبروتوكول، واختبارات تكامل داخل العملية للوسيط، واختبارات تشغيل بيني تقود
الوسيط بعملاء Kafka مستقلين. تعمل المجموعة الكاملة دون خدمات خارجية.

## الأوامر

```sh
make test       # go test ./...
make race       # go test -race -timeout 600s ./...
make vet        # go vet ./...
make fmt-check  # fail if cmd or internal is not gofmt-clean
```

نجح آخر تشغيل لـ `go test ./...` و`go test -race -count=1 -timeout 600s ./...`
على هذا الجهاز (Linux 7.3.6، Go 1.27.4) في كل حزمة. هذه أزمنة تشغيل كشف
التسابق:

```text
ok  github.com/Sifr-Dev/Flux/internal/broker    9.458s
ok  github.com/Sifr-Dev/Flux/internal/cli       1.037s
ok  github.com/Sifr-Dev/Flux/internal/client    1.018s
ok  github.com/Sifr-Dev/Flux/internal/protocol  1.020s
ok  github.com/Sifr-Dev/Flux/internal/record    1.018s
ok  github.com/Sifr-Dev/Flux/internal/storage   1.391s
```

## التخزين والاستعادة

تعمل اختبارات `internal/storage` على ملفات حقيقية وتغطي أنماط الفشل المهمة لسجل
مقسّم:

| الاختبار | ما يتحقق منه |
| --- | --- |
| `TestAppendFetchRoundtrip` | الإزاحات والترتيب وعمليات الجلب الكاملة والعلامات المائية العليا |
| `TestRecoveryTruncatesPartialTail` | عطل أثناء الإلحاق يفقد الذيل الجزئي فقط |
| `TestRecoveryTruncatesCorruptCRC` | دفعة تالفة تُزال مع كل ما يليها |
| `TestRecoveryDropsEverythingAfterCorruption` | الاستعادة تتوقف عند أول بايت غير صالح، لا عند أول دفعة غير صالحة |
| `TestTimestampLookup` | فهرسة الطوابع الزمنية وقيم الأقدم والأحدث الحارسة |
| `TestRetentionBySize` | أقدم المقاطع المختومة تُزال ويبقى المقطع النشط |
| `TestRetentionByTime` | احتفاظ الزمن يستخدم أحدث سجل في المقطع |
| `TestConcurrentAppendFetch` | الإلحاق والجلب تحت كاشف التسابق |
| `TestWaitForData` | إيقاظ الاستعلام الطويل والمهلة والإلغاء |
| `TestAppendRollsBeforeAddressingOverflow` | المقطع يتدحرج قبل تجاوز حقول الفهرس 32 بت |
| `TestAppendFailureRollsBackIndex` | كتابة بيانات فاشلة تزيل مدخل الفهرس الذي سبقها |
| `TestRollSealsDirtySegment` | المقطع يُزامن قبل أن يتوقف عن كونه نشطًا |
| `TestOpenRejectsOffsetGap` | فجوة بين مقطعين ترفض الفتح |
| `TestEmptySegmentAndIndexFiles` | الذيول الفارغة تُستعاد دون اختراع إزاحات |
| `FuzzAppend` | بايتات عشوائية لا تُفزع مسار الإلحاق ولا تفسد الاستعادة |

تُهيَّأ أداة اختبار الإلحاق العشوائي بدفعات صالحة وتعمل تحت `go test`.
ويمرّ `TestAppendRandomPayloads` على المسار نفسه بمدخل عشوائي حتمي.

## السجلات والبروتوكول

تختبر `internal/record` بناء الدفعات والتحقق منها ورفض CRC ورفض الضغط وقواعد
دلتا الإزاحة والمفاتيح والقيم الفارغة وفك ترميز مجموعة الدفعات. وتختبر
`internal/protocol` المرمّز الأولي والترويسات الكلاسيكية والمرنة وبايتات ApiVersions
v0 الذهبية وكل طلب واستجابة منفّذين ذهابًا وإيابًا وApiVersions v3 المرن وجدول
الإصدارات المعلن. اختبارات البروتوكول مستقلة عن الوسيط، والبايتات الذهبية مع
اختبارات العملاء المستقلين تحمي من تغيير في المرمّز يرمّز ويفكّ الترميز بشكل
متماثل لكنه لم يعد يطابق Kafka.

## تكامل الوسيط

تشغّل `internal/broker` وسيطًا حقيقيًا على منفذ عابر على الواجهة المرجعية:

- Produce وFetch وMetadata عبر اتصالات خام.
- مسارات نجاح CreateTopics وأخطائه.
- الدفعات الفارغة، وacks 0 و1 و-1، ورفض الدفعات المضغوطة.
- استعلام طويل يوقظ جلبًا معلّقًا عند وصول سجل.
- مفاوضة ApiVersions عبر اتصال v3 خام.
- الإنتاج idempotent، وإعادات المحاولة المكررة، وعزل الحقبات.
- الانضمام والتعيين وعزل الأجيال وانتهاء الأعضاء ومسار مستهلك مجموعة كامل.
- بقاء تثبيت الإزاحات عبر إعادة تشغيل الوسيط.
- منتجون متزامنون يتشاركون موضوعًا.

## العملاء المستقلون

تستخدم اختبارات التشغيل البيني في `internal/broker/interop_franz_test.go`
[franz-go](https://github.com/twmb/franz-go)، وهو عميل Kafka مطوَّر بشكل مستقل.
الاعتمادية للاختبار فقط. تغطي الاختبارات:

- `TestFranzGoProduceFetch`: إنتاج idempotent، وبيانات وصفية، وإنشاء تلقائي،
  وListOffsets، وFetch عبر ثلاثة أقسام.
- `TestFranzGoConsumerGroup`: انضمام المجموعة، وتعيين الأقسام، والاستهلاك،
  وتثبيت الإزاحة عبر مستهلك المجموعة في franz-go.
- `TestFranzGoConcurrentProduce`: عدة منتجين يكتبون إلى موضوع واحد في آن واحد.

يستخدم البدء السريع في README الإصدار kcat 1.7.1 مع librdkafka 1.8.2. نُسخت
نصوص المستهلك المباشر ومستهلك المجموعة في ذلك الملف من تشغيلات مقابل وسيط Flux
محلي. أكمل kcat الإنتاج والجلب المباشر واستهلاك المجموعة مقابل مجموعة الواجهات
المعلنة، بما فيها مسار تثبيت الإزاحة والمغادرة عند إيقاف المجموعة.

لتكرار فحص العميل:

```sh
./bin/flux broker --listen 127.0.0.1:9092 --data-dir ./flux-data
./bin/flux topic create --topic events --partitions 3
printf '{"event":"created","id":1}\n' \
  | docker run --rm -i --network host edenhill/kcat:1.7.1 \
      -b 127.0.0.1:9092 -t events -P -p 0
docker run --rm --network host edenhill/kcat:1.7.1 \
  -b 127.0.0.1:9092 -t events -C -p 0 -o beginning -e -u
```

## ما لا يغطيه التحقق

- سلوك العقد المتعددة، لأن Flux لا نسخ متماثل فيه ولا بروتوكول عنقود.
- TLS وSASL، لأن المستمع لا يملكهما.
- المعاملات والضغط وضغط السجل والتخزين متعدد الطبقات، لأن الوسيط يرفض تلك
  الميزات.
- اختبارات تحمّل طويلة الأمد مع ضغط قرص مستمر أو انقطاع كهرباء متعمد. تُختبر
  الاستعادة بقطع الملفات على القرص وإتلافها، لا بفصل الطاقة عن الجهاز.
- انقسام الشبكة وفقدان الحزم والروابط عالية الكمون بين العميل والوسيط.
- أنظمة ملفات Windows وغير Linux. تتبع المسارات وfsync ومزامنة المجلدات دلالات
  POSIX.

</div>
