import smtplib
from email.message import EmailMessage

from pyspark import pipelines as dp

sender = "abhiprojects79@gmail.com"
receiver = "abhiprojects79@gmail.com"
password = dbutils.secrets.get(scope="minibank-scope", key="databricksAlerts")

def send_alert(subject, body_html):
    msg = EmailMessage()
    msg["From"] = sender
    msg["To"] = receiver
    msg["Subject"] = subject
    msg.set_content("This email requires an HTML-capable email client.")
    msg.add_alternative(body_html, subtype="html")

    with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
        server.login(sender, password)
        server.send_message(msg)

@dp.foreach_batch_sink(name="fraud_alert_email_sink")
def fraud_alert_email_sink(df, batch_id):
    if df.isEmpty(): #no new fraud events in this micro-batch, skip the email
        return

    try:
        rows = df.select(
            "transaction_id"
            ,"first_name"
            ,"last_name"
            ,"amount"
            ,"Setlimit"
            ,"merchant_name"
            ,"transaction_timestamp"
        ).collect()

        headers = ["Transaction ID", "Customer", "Amount", "Limit", "Merchant", "Timestamp"]

        def td(value):
            return f"<td style='padding:6px 12px;border:1px solid #999;'>{value}</td>"

        body_rows = ""
        for r in rows:
            customer = f"{r['first_name']} {r['last_name']}"
            body_rows += (
                "<tr>"
                + td(r['transaction_id'])
                + td(customer)
                + td(r['amount'])
                + td(r['Setlimit'])
                + td(r['merchant_name'])
                + td(r['transaction_timestamp'])
                + "</tr>"
            )

        header_row = "".join(f"<th style='padding:6px 12px;border:1px solid #999;background-color:#f2f2f2;text-align:left;'>{h}</th>" for h in headers)

        body_html = f"""\
<html>
  <body>
    <p>Transactions where amount breached the customer transaction_limit:</p>
    <table style='border-collapse:collapse;border:1px solid #999;'>
      <tr>{header_row}</tr>
      {body_rows}
    </table>
  </body>
</html>"""

        send_alert(f"Minibank fraud alert: {len(rows)} transaction(s) breached transaction limit", body_html)
    except Exception as e:
        send_alert("Pipeline FAILED", f"<p>Error: {e}</p>")
        raise

@dp.append_flow(target="fraud_alert_email_sink")
def fraud_alert_email_flow():
    return spark.readStream.table("minibank.gold.fraud_transactions")