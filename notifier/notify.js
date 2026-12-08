// Runs on GitHub Actions on a schedule. Finds new (notified == false) requests and
// sends an FCM push to matching donors. No Cloud Functions needed (works on Firebase Spark).
const admin = require("firebase-admin");

const sa = process.env.FIREBASE_SERVICE_ACCOUNT;
if (!sa) {
  console.error("FIREBASE_SERVICE_ACCOUNT secret is not set");
  process.exit(1);
}
admin.initializeApp({ credential: admin.credential.cert(JSON.parse(sa)) });
const db = admin.firestore();

// Recipient group -> donor groups that can give to them
// (used ONLY when the requester ticks "also notify compatible blood types")
const COMPATIBLE = {
  "A+": ["A+", "A-", "O+", "O-"],
  "A-": ["A-", "O-"],
  "B+": ["B+", "B-", "O+", "O-"],
  "B-": ["B-", "O-"],
  "AB+": ["A+", "A-", "B+", "B-", "AB+", "AB-", "O+", "O-"],
  "AB-": ["A-", "B-", "AB-", "O-"],
  "O+": ["O+", "O-"],
  "O-": ["O-"],
};

const EXPIRE_AFTER_DAYS = 3; // open requests older than this become "expired"
const gapDays = (g) => (g === "female" ? 120 : 90);
const millis = (ts) => (ts && ts.toMillis ? ts.toMillis() : 0);

function isEligible(u) {
  if (!u.lastDonationDate) return true;
  const days = (Date.now() - u.lastDonationDate.toDate().getTime()) / 86400000;
  return days >= gapDays(u.gender);
}

// One phone can be logged into many accounts, so the same FCM token may sit in many
// user documents. Only the account that saved the token LAST really owns the phone.
async function isTokenOwner(uid, token, ts) {
  const same = await db.collection("users").where("fcmToken", "==", token).get();
  let owner = true;
  same.forEach((d) => {
    if (d.id !== uid && millis(d.data().tokenUpdatedAt) > ts) owner = false;
  });
  return owner;
}

async function removeToken(token) {
  const snap = await db.collection("users").where("fcmToken", "==", token).get();
  for (const d of snap.docs) {
    await d.ref.update({ fcmToken: admin.firestore.FieldValue.delete() });
  }
}

async function notifyRequest(doc) {
  const req = doc.data();

  // Exact blood group by default. Compatible groups only if the requester asked for it.
  const groups =
    req.allowCompatible === true
      ? COMPATIBLE[req.bloodGroup] || [req.bloodGroup]
      : [req.bloodGroup];

  const requesterDoc = await db.collection("users").doc(req.requesterId).get();
  const requesterToken = requesterDoc.exists ? requesterDoc.data().fcmToken : null;

  const snap = await db
    .collection("users")
    .where("bloodGroup", "in", groups)
    .where("district", "==", req.district)
    .where("isAvailable", "==", true)
    .get();

  const tokens = [];
  for (const d of snap.docs) {
    const u = d.data();
    if (d.id === req.requesterId) continue; // never notify the requester
    if (!isEligible(u)) continue;
    if (!u.fcmToken) continue;
    if (u.fcmToken === requesterToken) continue; // requester's own phone
    if (!(await isTokenOwner(d.id, u.fcmToken, millis(u.tokenUpdatedAt)))) continue;
    if (!tokens.includes(u.fcmToken)) tokens.push(u.fcmToken);
  }

  let sent = 0;
  if (tokens.length > 0) {
    const urgent = req.urgency === "urgent";
    const bags = Number(req.bags) || 1;
    const message = {
      notification: {
        title: urgent
          ? `URGENT: ${req.bloodGroup} blood needed`
          : `${req.bloodGroup} blood needed`,
        body: `${bags} bag${bags > 1 ? "s" : ""} at ${req.hospital}, ${req.upazila}, ${req.district}`,
      },
      data: { requestId: doc.id, type: "blood_request" },
      android: {
        priority: "high",
        notification: { channelId: "blood_requests", sound: "default" },
      },
    };
    for (let i = 0; i < tokens.length; i += 500) {
      const batch = tokens.slice(i, i + 500);
      const res = await admin.messaging().sendEachForMulticast({ ...message, tokens: batch });
      sent += res.successCount;
      for (let j = 0; j < res.responses.length; j++) {
        const r = res.responses[j];
        const code = r.error && r.error.code;
        if (
          !r.success &&
          (code === "messaging/registration-token-not-registered" ||
            code === "messaging/invalid-registration-token")
        ) {
          await removeToken(batch[j]); // dead token, clean it up
        }
      }
    }
  }

  // Always mark as notified, otherwise it would be re-sent on every run
  await doc.ref.update({
    notified: true,
    notifiedAt: admin.firestore.FieldValue.serverTimestamp(),
    notifiedCount: sent,
  });
  console.log(`Request ${doc.id}: ${tokens.length} donor(s) matched, ${sent} sent`);
}

async function expireOld() {
  const cutoff = new Date(Date.now() - EXPIRE_AFTER_DAYS * 86400000);
  const open = await db.collection("requests").where("status", "==", "open").get();
  const old = open.docs.filter((d) => {
    const t = d.data().createdAt;
    return t && t.toDate() < cutoff;
  });
  for (const d of old) await d.ref.update({ status: "expired" });
  if (old.length) console.log(`Expired ${old.length} old request(s)`);
}

// Tell the requester when donors accept (checked on every run, no extra index needed)
async function notifyAccepts() {
  const since = new Date(Date.now() - EXPIRE_AFTER_DAYS * 86400000);
  const recent = await db.collection("requests").where("createdAt", ">", since).get();
  for (const doc of recent.docs) {
    const req = doc.data();
    const total = Number(req.acceptedCount) || 0;
    const done = Number(req.acceptNotifiedCount) || 0;
    if (total <= done) continue;
    try {
      const resSnap = await doc.ref.collection("responses").get();
      const fresh = resSnap.docs.filter(
        (r) => ["accepted", "donated"].includes(r.data().status) && !r.data().requesterNotified
      );
      const requester = await db.collection("users").doc(req.requesterId).get();
      const token = requester.exists ? requester.data().fcmToken : null;
      for (const r of fresh) {
        if (token) {
          const donor = await db.collection("users").doc(r.id).get();
          const first = ((donor.exists && donor.data().name) || "A donor").split(" ")[0];
          try {
            await admin.messaging().send({
              token,
              notification: {
                title: "A donor accepted your request",
                body: `${first} can donate ${req.bloodGroup} blood at ${req.hospital}. Open BloodLink to contact them.`,
              },
              data: { requestId: doc.id, type: "request_accepted" },
              android: {
                priority: "high",
                notification: { channelId: "blood_requests", sound: "default" },
              },
            });
          } catch (e) {
            console.error(`Accept push failed for ${doc.id}:`, e.message);
          }
        }
        await r.ref.update({ requesterNotified: true });
      }
      await doc.ref.update({ acceptNotifiedCount: total });
      console.log(`Request ${doc.id}: ${fresh.length} accept notification(s)`);
    } catch (e) {
      console.error(`Accepts for ${doc.id} failed:`, e.message);
    }
  }
}

(async () => {
  const pending = await db
    .collection("requests")
    .where("notified", "==", false)
    .where("status", "==", "open")
    .get();
  console.log(`${pending.size} pending request(s)`);
  for (const doc of pending.docs) {
    try {
      await notifyRequest(doc);
    } catch (e) {
      console.error(`Request ${doc.id} failed:`, e.message);
    }
  }
  await notifyAccepts();
  await expireOld();
})().catch((e) => {
  console.error(e);
  process.exit(1);
});
