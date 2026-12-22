# CICDDoS2019

- Page: https://www.unb.ca/cic/datasets/ddos-2019.html
- The download link there leads to a registration form (name, email, organisation,
  job title, country): http://cicresearch.ca/CICDataset/CICDDoS2019/
- Download CSV flow files only, not PCAPs.
- Cite: Sharafaldin et al., "Developing Realistic Distributed Denial of Service (DDoS)
  Attack Dataset and Taxonomy", ICCST 2019.

## Expectations to verify on the real files
- About 70 million flows, roughly 114,000 benign (published counts, arXiv 2306.17190).
- Day 01-12 is for training, 03-11 for testing.
- The dataset page lists PortScan on the second day; the CSVs may say Portmap.
- Column names have leading spaces; rate columns contain Infinity and NaN.
