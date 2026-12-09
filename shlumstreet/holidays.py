from datetime import timedelta

def observed(d):
    return d-timedelta(days=1) if d.weekday()==5 else d+timedelta(days=1) if d.weekday()==6 else d

def holidays(year):
    from datetime import date
    result={observed(date(y,m,d)) for y in (year-1,year,year+1) for m,d in ((1,1),(6,19),(7,4),(11,11),(12,25))}
    for month,weekday,n in ((1,0,3),(2,0,3),(9,0,1),(10,0,2),(11,3,4)):
        d=date(year,month,1)
        result.add(d+timedelta(days=(weekday-d.weekday())%7+7*(n-1)))
    d=date(year,6,1)-timedelta(days=1)
    result.add(d-timedelta(days=d.weekday()))
    # Good Friday is an additional US securities-market closure.
    a=year%19;b=year//100;c=year%100;d=b//4;e=b%4;f=(b+8)//25;g=(b-f+1)//3
    h=(19*a+b-d-g+15)%30;i=c//4;k=c%4;l=(32+2*e+2*i-h-k)%7;m=(a+11*h+22*l)//451
    month=(h+l-7*m+114)//31;day=(h+l-7*m+114)%31+1
    result.add(date(year,month,day)-timedelta(days=2))
    return result

def next_settlement_day(at):
    day=at.date()+timedelta(days=1)
    while day.weekday()>4 or day in holidays(day.year): day+=timedelta(days=1)
    return at.replace(year=day.year,month=day.month,day=day.day,hour=14,minute=0,second=0,microsecond=0)
