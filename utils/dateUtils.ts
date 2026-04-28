export const DAYS_ES = ['Dom', 'Lun', 'Mar', 'Mié', 'Jue', 'Vie', 'Sáb'];
export const DAYS_FULL_ES = ['Domingo', 'Lunes', 'Martes', 'Miércoles', 'Jueves', 'Viernes', 'Sábado'];
export const MONTHS_ES = [
  'Enero', 'Febrero', 'Marzo', 'Abril', 'Mayo', 'Junio',
  'Julio', 'Agosto', 'Septiembre', 'Octubre', 'Noviembre', 'Diciembre',
];

export const todayStr = (): string => new Date().toISOString().split('T')[0];

export const formatDate = (date: string | Date): string => {
  const d = typeof date === 'string' ? new Date(date + 'T00:00:00') : date;
  return `${d.getDate()} de ${MONTHS_ES[d.getMonth()]}`;
};

export const formatDateShort = (date: string | Date): string => {
  const d = typeof date === 'string' ? new Date(date + 'T00:00:00') : date;
  return `${d.getDate()} ${MONTHS_ES[d.getMonth()].slice(0, 3)}`;
};

export const formatTime = (isoString: string): string => {
  const d = new Date(isoString);
  const h = d.getHours().toString().padStart(2, '0');
  const m = d.getMinutes().toString().padStart(2, '0');
  return `${h}:${m}`;
};

export const formatDayOfWeek = (date: string): string => {
  const d = new Date(date + 'T00:00:00');
  return DAYS_FULL_ES[d.getDay()];
};

export const formatRelativeDate = (date: string): string => {
  const today = todayStr();
  const tomorrow = addDays(today, 1);
  const yesterday = addDays(today, -1);
  if (date === today) return 'Hoy';
  if (date === tomorrow) return 'Mañana';
  if (date === yesterday) return 'Ayer';
  const d = new Date(date + 'T00:00:00');
  const diff = Math.round((d.getTime() - new Date(today + 'T00:00:00').getTime()) / 86400000);
  if (diff > 0 && diff <= 7) return `En ${diff} días`;
  if (diff < 0) return `Hace ${Math.abs(diff)} días`;
  return formatDate(date);
};

export const addDays = (date: string, days: number): string => {
  const d = new Date(date + 'T00:00:00');
  d.setDate(d.getDate() + days);
  return d.toISOString().split('T')[0];
};

export const getWeekDates = (date: string): string[] => {
  const d = new Date(date + 'T00:00:00');
  const day = d.getDay();
  const monday = new Date(d);
  monday.setDate(d.getDate() - (day === 0 ? 6 : day - 1));
  return Array.from({ length: 7 }, (_, i) => {
    const dd = new Date(monday);
    dd.setDate(monday.getDate() + i);
    return dd.toISOString().split('T')[0];
  });
};

export const getMonthDates = (year: number, month: number): (string | null)[] => {
  const firstDay = new Date(year, month, 1).getDay();
  const daysInMonth = new Date(year, month + 1, 0).getDate();
  const offset = firstDay === 0 ? 6 : firstDay - 1;
  const dates: (string | null)[] = Array(offset).fill(null);
  for (let d = 1; d <= daysInMonth; d++) {
    const dd = new Date(year, month, d);
    dates.push(dd.toISOString().split('T')[0]);
  }
  return dates;
};

export const isToday = (date: string): boolean => date === todayStr();

export const isPast = (date: string): boolean => date < todayStr();

export const isFuture = (date: string): boolean => date > todayStr();

export const getDuration = (start: string, end: string): string => {
  const diff = Math.round((new Date(end).getTime() - new Date(start).getTime()) / 60000);
  if (diff < 60) return `${diff} min`;
  const h = Math.floor(diff / 60);
  const m = diff % 60;
  return m > 0 ? `${h}h ${m}min` : `${h}h`;
};

export const greetingByTime = (): string => {
  const hour = new Date().getHours();
  if (hour < 12) return 'Buenos días';
  if (hour < 18) return 'Buenas tardes';
  return 'Buenas noches';
};
