# StudyZone على Vercel

## الملفات
- `api/index.py`: نقطة الدخول اللي Vercel بيشغّلها لكل طلب.
- `api/studyzone_backend.py`: الباك اند (نفس الملف اللي في `backend/`).
- `studyzone.html`: الموقع، بيتعرض من `/`.
- `vercel.json`: الـ rewrites والـ Cron.

## قبل النشر
1. **قاعدة بيانات دائمة (إلزامية)**: Turso.
   - `TURSO_URL`: رابط قاعدة البيانات (`libsql://...` أو `https://...`).
   - `TURSO_TOKEN`: توكن الوصول.
   من غيرهم البيانات بتتمسح بين الطلبات (تخزين مؤقت في `/tmp`).
2. `ADMIN_TOKEN`: كلمة سر صفحة الإدارة. لازم تتحط قبل النشر.
3. `CRON_SECRET`: سر لمزامنة Vercel Cron. Vercel بيبعته تلقائياً في هيدر `Authorization`.
4. `YOUTUBE_API_KEY`: مفتاح YouTube Data API.
5. `PUBLIC_URL`: الدومين بتاعك على HTTPS (لإشعارات يوتيوب الفورية). اختياري.

## الـ Cron
- خطة Hobby بتشغّل Cron مرة في اليوم بس (`0 3 * * *`).
- لو عايز مزامنة كل 15 دقيقة: خطة Pro، أو خدمة خارجية تضرب `GET /api/sync` بالهيدر `Authorization: Bearer <CRON_SECRET>`.

## تشغيل محلي للتجربة
```bash
cd vercel
vercel dev
```
(محتاج Vercel CLI. من غيره، شغّل `backend/studyzone_backend.py --demo` بدل الـ Vercel.)

## ملاحظات
- المسارات (rewrites) والـ Cron ما اتجربوش على Vercel الحقيقي. ده أول حاجة تتأكد منها بعد النشر.
- الـ Turso adapter اتجرب على سيرفر محاكي للبروتوكول، مش على Turso الحقيقي.
