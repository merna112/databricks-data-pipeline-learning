# مشروع تعلّم Data Engineering وDatabricks

مشروع صغير وحقيقي لبناء **Data Pipeline** محليًا باستخدام Python وSQL.
الهدف منه أن تفهمي الفكرة وتقدري تشرحيها في إنترفيو، قبل تشغيل نفس الفكرة على Databricks.

> **مهم:** هذا المشروع لم يُشغَّل على Databricks. هو محاكاة تعليمية محلية لنفس المفاهيم:
> Bronze/Silver/Gold، التنظيف والتحقق، والتحويلات بـSQL. لا يحتاج مفاتيح أو حسابات خارجية.

## الفكرة في دقيقة

عندنا طلبات شراء `orders.csv` وبيانات عملاء `customers.json`.
البيانات الخام فيها مشاكل مقصودة: طلب مكرر، عميل غير موجود، كمية سالبة، سعر غير صالح، وعميل مفقود.

الـPipeline يمر بثلاث مراحل، وهي ما يسمى **Medallion Architecture**:

| المرحلة | معناها | ما يحدث هنا |
|---|---|---|
| **Bronze** | البيانات كما وصلت | نسخ CSV وJSON دون تنظيف، للحفاظ على الأصل وإمكانية إعادة المعالجة |
| **Silver** | بيانات نظيفة وموثوقة | تحويل الأنواع، التحقق من القيم، إزالة التكرار، عزل الصفوف الخاطئة، وحساب `total_amount` |
| **Gold** | بيانات جاهزة للتحليل | جداول مجمعة بـSQL: المبيعات اليومية، مبيعات كل عميل، ومبيعات كل منتج |

تشبيه سريع: Bronze هي الخضار كما اشتريتِه، Silver بعد الغسيل والتقطيع، وGold هي الطبق الجاهز للتقديم.

## تشغيل المشروع

من داخل مجلد المشروع:

```bash
cd ~/workspace/projects/databricks-data-pipeline-learning
python3 src/pipeline.py
```

النتيجة المتوقعة:

```text
Pipeline finished successfully
Raw orders: 12
Silver orders: 7
Rejected orders: 4
Duplicate orders removed: 1
Gold tables: daily_sales, customer_sales, product_sales
```

تشغيل الاختبارات:

```bash
python3 -m unittest discover -s tests -v
```

النتيجة المتوقعة: نجاح اختبارين، أحدهما للتنظيف والآخر للـPipeline كاملًا وإجمالي الإيرادات.

## المخرجات

بعد التشغيل ستجدين:

```text
output/
├── bronze/
│   ├── orders.csv
│   └── customers.json
├── silver/
│   ├── orders.csv
│   ├── customers.csv
│   └── rejected_orders.csv
└── gold/
    ├── gold.db
    ├── daily_sales.csv
    ├── customer_sales.csv
    └── product_sales.csv
```

افتحي الملفات بهذا الترتيب لتتبع رحلة البيانات:

1. `data/raw/orders.csv` — لاحظي الأخطاء المقصودة.
2. `output/silver/orders.csv` — الطلبات الصالحة فقط، مع `total_amount`.
3. `output/silver/rejected_orders.csv` — كل صف مرفوض وسبب الرفض.
4. `output/gold/daily_sales.csv` — الإيرادات اليومية للطلبات المكتملة فقط.
5. `sql/gold_transforms.sql` — استعلامات SQL التي صنعت جداول Gold.

إجمالي إيرادات الطلبات المكتملة في البيانات التجريبية هو **10,060.50 EGP**.
الطلب الملغي موجود في Silver لأنه بيانات صحيحة، لكنه لا يدخل حسابات Gold.

## أين الكود؟

- `src/pipeline.py`
  - `ingest_bronze`: استقبال البيانات الخام وحفظها كما هي.
  - `clean_silver`: التحقق والتنظيف وإزالة التكرار.
  - `build_gold`: تحميل Silver إلى SQLite وتشغيل SQL.
  - `run_pipeline`: ربط المراحل الثلاث.
- `sql/gold_transforms.sql`: تحويلات Gold باستخدام `JOIN` و`GROUP BY` و`SUM`.
- `tests/test_pipeline.py`: اختبارات للتنظيف والمخرجات والإيرادات.
- `data/raw/`: بيانات العينة.

## علاقته بـDatabricks وSpark وDelta Lake

| في هذا المشروع المحلي | المقابل المفاهيمي في Databricks |
|---|---|
| ملفات CSV/JSON في Bronze | ملفات أو جداول Delta في طبقة Bronze |
| Python لتنظيف البيانات | PySpark DataFrame transformations |
| SQLite وSQL | Spark SQL على جداول Delta |
| ملفات Gold CSV وقاعدة SQLite | جداول Delta جاهزة للتقارير وBI وAI |
| تشغيل يدوي من Terminal | Databricks Jobs مجدولة أو مشغلة عند وصول بيانات |

- **Apache Spark:** محرك لمعالجة بيانات كبيرة موزعة على أكثر من جهاز. هنا البيانات صغيرة، لذلك Python العادية تكفي للتعلم.
- **Delta Lake:** صيغة تخزين جداول تضيف معاملات ACID، تتبع الإصدارات، وإمكانية تحديث/حذف البيانات بأمان فوق ملفات Parquet.
- **Databricks:** منصة سحابية تجمع Spark وDelta Lake وأدوات Notebooks وJobs والحوكمة في مكان واحد.

لا يعني تشابه المفاهيم أن هذا المشروع خبرة Databricks إنتاجية. الصياغة الصادقة حاليًا:
**Currently learning Databricks, data engineering, and data pipelines through a local Bronze/Silver/Gold project.**

## خطة البدء خطوة بخطوة

### اليوم الأول: افهمي الرحلة

1. شغّلي `python3 src/pipeline.py`.
2. قارني Raw وSilver وRejected.
3. اقرئي `clean_silver` وحددي أين يتم رفض كل نوع خطأ.
4. شغّلي الاختبارات.

### اليوم الثاني: عدّلي بنفسك

1. أضيفي طلبًا صحيحًا جديدًا إلى `data/raw/orders.csv`.
2. أضيفي طلبًا خاطئًا واحدًا.
3. أعيدي التشغيل وتوقعي النتيجة قبل فتح المخرجات.
4. اكتبي استعلام Gold جديدًا، مثل الإيرادات حسب المدينة.

### بعد ذلك: انقليه إلى Databricks

تحققي أولًا من توفر Databricks Community Edition أو Free Edition أو نسخة تجريبية في حسابك/منطقتك؛ التوفر والحدود قد يتغيران، ولا تفترضي أنه متاح دائمًا.

1. أنشئي Notebook.
2. ارفعي ملفي العينة إلى Workspace أو Volume حسب ما تتيحه النسخة.
3. اقرئي CSV وJSON باستخدام `spark.read`.
4. أعيدي كتابة تنظيف Silver باستخدام PySpark: `filter`, `dropDuplicates`, `withColumn`, و`join`.
5. احفظي Bronze وSilver وGold كجداول Delta إن كانت النسخة تسمح.
6. شغّلي استعلامات Gold بـSpark SQL.
7. قارني النتائج بالمشروع المحلي: 7 طلبات Silver وإيرادات 10,060.50 EGP.
8. وثّقي ما نفذتِه فعلًا فقط، ثم حدّثي الـCV من Currently Learning إلى مشروع Databricks حقيقي.

## أسئلة مراجعة للإنترفيو

حاولي الإجابة بصوتك قبل قراءة التلميح:

1. **ما الفرق بين Bronze وSilver وGold؟**  
   تلميح: خام، نظيف، جاهز للتحليل.
2. **لماذا نحتفظ بالبيانات الخام؟**  
   تلميح: التدقيق، تتبع الأخطاء، وإعادة المعالجة عند تغيير القواعد.
3. **ماذا نفعل بالصفوف الخاطئة بدل حذفها بصمت؟**  
   تلميح: عزلها مع سبب الرفض للمراجعة.
4. **ما الفرق بين ETL وELT؟**  
   تلميح: ترتيب التحويل مقارنة بالتحميل إلى وجهة التخزين.
5. **لماذا Spark بدل Python العادية؟**  
   تلميح: التوزيع والتوازي عندما تكبر البيانات.
6. **ماذا تضيف Delta Lake فوق Parquet؟**  
   تلميح: ACID، سجل معاملات، وإصدارات.
7. **كيف تتحققين أن الـPipeline صحيح؟**  
   تلميح: اختبارات، أعداد صفوف، أسباب رفض، ومجاميع مالية متوقعة.

## شرح جاهز لمدة 30 ثانية

> بنيت مشروع تعلم محليًا لبناء Data Pipeline بمعمارية Bronze/Silver/Gold. أستقبل طلبات CSV وعملاء JSON، أحتفظ بالخام في Bronze، ثم أنظف وأتحقق وأزيل التكرار وأعزل الأخطاء في Silver، وبعدها أستخدم SQL لبناء جداول Gold للمبيعات اليومية والعملاء والمنتجات. المشروع مختبر محليًا، وخطوتي التالية هي إعادة تنفيذه بـPySpark وDelta Lake على Databricks.
