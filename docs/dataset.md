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
