import requests
import time
import random
from datetime import datetime

class SimpleRemotiveScraper:
    def __init__(self):
        self.base_url = "https://remotive.com"
        self.api_url = f"{self.base_url}/api/remote-jobs"
        self.headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36',
            'Accept': 'application/json',
        }
    
    def search_jobs(self, query="data engineer", location="Remote", num_pages=1):
        """
        Scraper des jobs depuis Remotive en simulant le comportement du scraper Indeed
        """
        jobs = []
        for page in range(num_pages):
            try:
                params = {
                    'search': query,
                    'limit': 50  # Remotive API max limit
                }
                print(f"🔍 Fetching jobs from API: {self.api_url} (page {page + 1})")
                
                response = requests.get(
                    self.api_url,
                    headers=self.headers,
                    params=params,
                    timeout=15
                )
                
                time.sleep(random.uniform(1, 3))
                
                if response.status_code != 200:
                    print(f"❌ Failed to fetch page {page + 1}")
                    continue
                
                data = response.json()
                raw_jobs = data.get('jobs', [])
                
                for job in raw_jobs:
                    # Filtrer par query si nécessaire
                    if query.lower() in job.get('title', '').lower() or \
                       query.lower() in job.get('description', '').lower():
                        job_data = self._extract_job_data(job)
                        jobs.append(job_data)
                
            except Exception as e:
                print(f"❌ Error: {e}")
        
        if not jobs:
            print("⚠️ No jobs scraped, generating test data...")
            jobs = self._generate_test_data(query, location, 20)
        
        return jobs
    
    def _extract_job_data(self, job):
        """
        Extraire et formater un job depuis l'API Remotive
        """
        try:
            return {
                "title": job.get('title', 'N/A'),
                "company": job.get('company_name', 'N/A'),
                "location": job.get('candidate_required_location', 'Remote'),
                "salary": job.get('salary', 'Non spécifié'),
                "date_posted": job.get('publication_date', datetime.now().strftime("%Y-%m-%d")),
                "description": job.get('description', 'N/A')[:500],
                "url": job.get('url', f"{self.base_url}/remote-jobs"),
                "scraped_at": datetime.now().isoformat()
            }
        except:
            return None
    
    def _generate_test_data(self, query, location, count=20):
        """
        Générer des données factices
        """
        jobs = []
        titles = ["Senior Data Engineer", "ML Engineer", "Data Scientist", "Backend Developer", "DevOps Engineer"]
        companies = ["TechCorp", "DataSolutions", "AI Innovations", "CloudCompany", "StartupXYZ"]
        locations = ["Remote (Worldwide)", "Remote (EU)", "Remote (US)", "Remote (EMEA)", "Anywhere"]
        salaries = ["60k-80k USD", "80k-120k USD", "120k-180k USD", "Non spécifié"]
        
        for i in range(count):
            job = {
                "title": random.choice(titles),
                "company": random.choice(companies),
                "location": random.choice(locations),
                "salary": random.choice(salaries),
                "date_posted": datetime.now().strftime("%Y-%m-%d"),
                "description": f"Exciting opportunity for {query}. Work remotely with a great team!",
                "url": f"{self.base_url}/remote-jobs/test-job-{i}",
                "scraped_at": datetime.now().isoformat()
            }
            jobs.append(job)
        
        return jobs
