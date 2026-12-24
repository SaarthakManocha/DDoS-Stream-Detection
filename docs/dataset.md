# CICDDoS2019

- Page: https://www.unb.ca/cic/datasets/ddos-2019.html
- The download link there leads to a registration form (name, email, organisation,
  job title, country): http://cicresearch.ca/CICDataset/CICDDoS2019/
- Download CSV flow files only, not PCAPs.
- Cite: Sharafaldin et al., "Developing Realistic Distributed Denial of Service (DDoS)
  Attack Dataset and Taxonomy", ICCST 2019.

## Checked on the real files (T3)
- 70,427,637 flows, 113,828 benign: 50,063,112 (56,863 benign) on 01-12 and 20,364,525
  (56,965 benign) on 03-11. Published: about 70 million and 114,000 (arXiv 2306.17190).
- Day 01-12 is for training, 03-11 for testing.
- The second day's CSVs say Portmap; no PortScan label occurs in either day.
- Column names have leading spaces. In the prepared sample only Flow Bytes/s and Flow Packets/s
  have missing values (Infinity or NaN in the CSV), about 3.5% of rows.
- WebDDoS has only 439 flows (01-12) and UDPLag only 1,873 on 03-11: treat their scores with care.
- Attacks on 01-12 ran one after another; benign flows span the whole day.

# CSE-CIC-IDS2018 (the different network, T12 and T13)
- Page: https://www.unb.ca/cic/datasets/ids-2018.html. Files from the public bucket cse-cic-ids2018, folder
  "Processed Traffic Data for ML Algorithms", downloaded by the chat.
- `Thuesday-20-02-2018_TrafficForML_CICFlowMeter.csv` (its real spelling) in data/raw_ids2018/20-02: 7,372,557 benign and
  576,191 LOIC-HTTP flows. Kept: 500,000 and 100,000.
- `Wednesday-21-02-2018_TrafficForML_CICFlowMeter.csv` in data/raw_ids2018/21-02: 360,833 benign, 686,012 HOIC and 1,730
  LOIC-UDP flows. Kept: all benign, 100,000 and all LOIC-UDP. A partial day: it stops at Excel's row limit.
- `Thursday-22-02-2018_TrafficForML_CICFlowMeter.csv` in data/raw_ids2018/22-02: 1,048,213 benign flows, of which 9 dated January 1970 were
  dropped, and 362 web attacks, used only in the label check. Kept: 500,000 benign. A partial day (Excel's limit), no addresses.
  105,000 of the 500,000 are empty (two packets, one way), 30,764 of them with window 278 or 279.
- Shortened column names, mapped one by one in src/prepare_ids2018.py. No `Fwd Header Length.1`; in our prepared
  2019 data that column equals `Fwd Header Length` in every row. 21-02 has no addresses, source port or flow ID.
- Some long numbers are stored with three digits only (5.63E+07). No unreadable number or timestamp was found.
- Benign traffic on 21-02 is 99.5% TCP; on the other three days it is 60 to 70%.
- **Do not use the benign flows of 21-02.** 358,523 of 360,833 are the HOIC attack's own connections recorded from the server's
  side (src/check_labels.py). Its attack flows are usable, but 76% of the sampled HOIC flows are empty.
- 20-02: 47 of the 500,000 sampled benign flows link the victim and an attacker. The attack comes from 10 addresses.
- Known errors: Liu et al., IEEE CNS 2022, doi 10.1109/CNS56114.2022.9947235.

## Clock and calm periods (checked before T15 was scored, 2026-12-24)
- 20-02 is stamped with a 12-hour clock without AM/PM: hours run 8 to 12, then 1 to 7. The capture starts at 08:28, where the
  count jumps from 16 to 15,680 flows a minute. Minutes stamped 08:00 to 08:27 (8 to 62 flows) belong to the evening.
  src/watch_crowd.py adds 12 hours to everything stamped before 08:28. A few dozen evening flows an hour stamped 08:28 to 08:59
  cannot be told apart and stay in the morning. Read as written, 01:00 would look like calm time before the attack.
- Attack flows on 20-02: 10:13 to 11:16 (about 9,200 a minute, all TCP) and 13:14 to 13:29 (797 in total, all UDP although labelled
  LOIC-HTTP).
- 01-12 has no calm period: its first flow, 09:17:11, is labelled attack. On 03-11 the first attack label comes 2 seconds after the
  first flow. Before the big floods these are a few flows a minute between the attacker and the victim, mostly TCP.
