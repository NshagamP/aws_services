"""
dq_rules_config.py
===================
Points to the actual DQ rules CSV file (dataset/column/check definitions).
Change DQ_RULES_CONFIG_PATH here to move the rules file anywhere on disk --
no other code changes needed. main.py loads this pointer by default; pass
--config with a direct .csv path instead if you want to bypass it for a
one-off run.
"""

DQ_RULES_CONFIG_PATH = r"C:\MyData\Nag\Work\Courses\Python_DQ_Framework\dq_rules_config\dq_rules_config.csv"
